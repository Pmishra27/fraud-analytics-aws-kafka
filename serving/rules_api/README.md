****************************************
🧠 Rules API Service (rules_api/app.py)
*****************************************
Part of Fraud Analytics Bank – Streaming Decisioning Platform

📘 Overview

rules_api is a FastAPI-based microservice responsible for managing and distributing fraud detection rules across the system.
It centralizes rule configuration, version control, Redis persistence, and Kafka broadcasting for real-time updates.

🔍 Core Purpose

Maintain a single source of truth for risk-scoring thresholds and weights.

Store YAML-based rules configuration in Redis (DB=1).

Publish updates to Kafka topic rules.config.v1 for downstream consumers (feature_updator, risk_orchestrator, etc.).

Provide RESTful APIs for CRUD operations, auditing, and Prometheus metrics.

******************************************************************
⚙️ Key Features
******************************************************************
| Feature                    | Description                                                             |
|--------------------------- | ----------------------------------------------------------------------- |
| 🧩 **Central Rule Store** |Stores YAML rules under `rules:current` key in Redis DB=1.                |
| 📡 **Kafka Publisher**    | Broadcasts rules to topic `rules.config.v1` on every update.             |
| 🧮 **Versioned Updates**  | Each rule set has a version number auto-incremented per change.          |
| 🪶 **Profile Templates**  | Supports built-in rule profiles: `strict` and `demo`.                    |
| 🧾 **Audit Trail**        | Tracks every change in `rules:audit` Redis list with timestamp and author|
| 📊 **Prometheus Metrics** | Exposes operational metrics via `/metrics` for Grafana dashboards.       |
| 🔁 **Resilient Design**   | Works even if Kafka is temporarily unavailable (Redis is source of truth)|


🏗️ System Architecture

              +----------------------+
              |   Client / Admin UI  |
              +----------+-----------+
                         |
                         |  (REST API calls)
                         v
        +----------------------------------------+
        |        RULES API  (FastAPI Service)    |
        |----------------------------------------|
        | - /rules, /patch, /profile, /reload    |
        | - Validates JSON/YAML rules payloads   |
        | - Writes rules to Redis DB=1           |
        | - Publishes to Kafka topic             |
        +----------------+-----------------------+
                         |
         (1) Redis (DB=1) |     (2) Kafka publish
                         |              |
                         v              v
     +----------------+         +------------------------+
     | rules:current  |         |  topic: rules.config.v1 |
     | rules:audit    |         |  (YAML broadcast)       |
     +--------+-------+         +-----------+-------------+
              |                             |
              v                             v
   +------------------+          +--------------------------+
   | feature_updator  |          | risk_orchestrator        |
   |  - polls Redis   |          |  - subscribes to topic   |
   |  - loads latest  |          |  - hot-reloads configs   |
   +------------------+          +--------------------------+

**************************************************
1) Service startup & seeding
*************************************************
+---------------------+
|  Service starts up  |
+----------+----------+
           |
           v
+-------------------------------+
| Check Redis key: rules:current|
+-------------------------------+
        |            |
   (exists)       (missing)
        |            |
        v            v
   +---------------------+      +------------------------------------+
   | Do nothing (keep it)|      | Seed with profile (strict/demo)    |
   +----------+----------+      | -> write YAML to rules:current     |
              |                 | -> set metrics (version/time)      |
              |                 +----------------+-------------------+
              |                                  |
              v                                  v
        +-----------------------------+   +---------------------------+
        | Service ready to accept API |   | Service ready to accept   |
        | calls                       |   | API calls                 |
        +-----------------------------+   +---------------------------+
****************************************************************************
2) Full update (POST /rules)
**************************************************************************
Client (JSON/YAML)
        |
        v
+-----------------------+
| POST /rules           |
+-----------+-----------+
            |
            v
+-------------------------------+
| Parse as JSON else parse YAML |
+---------------+---------------+
                |
                v
+-------------------------------+
| Validate with RulesConfig     |
| (thresholds/weights/cutoffs)  |
+---------------+---------------+
                |
                v
+-----------------------------------------------+
| Determine version:                            |
|   new.version = payload.version OR (current+1)|
+----------------+------------------------------+
                 |
                 v
+----------------------------------------------+
| Save to Redis (rules:current) as YAML        |
| -> Audit: LPUSH rules:audit                  |
| -> Update metrics (version, last update ts)  |
+----------------+-----------------------------+
                 |
                 v
+----------------------------------------------+
| Publish YAML to Kafka (rules.config.v1)      |
| (non-fatal if publish fails)                 |
+----------------+-----------------------------+
                 |
                 v
+------------------------------+
| 200 OK { ok: true, version } |
+------------------------------+

*********************************************************************************
3) Partial update (PATCH /rules)
***********************************************************************************
Client (JSON/YAML patch)
        |
        v
+-----------------------+
| PATCH /rules          |
+-----------+-----------+
            |
            v
+-------------------------------+
| Parse payload                 |
+---------------+---------------+
                |
                v
+-------------------------------------------+
| Load current rules from Redis (as dict)   |
+------------------+------------------------+
                   |
                   v
+-------------------------------------------+
| Merge current + patch (deep-ish merge)    |
+------------------+------------------------+
                   |
                   v
+-------------------------------+
| Validate merged via RulesConfig|
+---------------+---------------+
                |
                v
[ then same “Save → Audit → Metrics → Kafka → 200 OK” as above ]

***********************************************************************

4) Apply a profile (POST /rules/profile/{name})
*************************************************

Client: /rules/profile/(demo|strict)
            |
            v
+-------------------------------+
| Validate name ∈ {demo,strict} |
+---------------+---------------+
                |
                v
+-----------------------------------+
| Build profile document            |
| (pre-baked thresholds/weights)    |
+------------------+----------------+
                   |
                   v
[ then same “Save → Audit → Metrics → Kafka → 200 OK” ]

**************************************************************************
5) Republish current config (POST /rules/reload)
****************************************************************************
Client
  |
  v
+--------------------+
| POST /rules/reload |
+---------+----------+
          |
          v
+-----------------------------+
| Load current from Redis     |
+--------------+--------------+
               |
               v
+-----------------------------+
| Publish to Kafka            |
+--------------+--------------+
               |
               v
+-----------------------------+
| 200 OK {republished: true}  |
+-----------------------------+

*****************************************************************************
6) Read/inspect endpoints
******************************************************************************
+-------------------+      +--------------------+      +---------------------+
|  GET /rules       |      | GET /rules/yaml    |      | GET /rules/audit    |
+---------+---------+      +---------+----------+      +----------+----------+
          |                          |                            |
          v                          v                            v
   Load from Redis          Load raw YAML text              LRange rules:audit
          |                          |                            |
          v                          v                            v
   Return JSON (validated)   Return plain YAML text         Return parsed list

********************************************************************************
7) Health & Metrics
******************************************************************************
GET /healthz:  ping Redis -> {status: ok|degraded, profile, redis info}

GET /metrics:  Prometheus text:
  - rules_updates_total, rules_patches_total
  - rules_profile_applied_total{profile}
  - rules_kafka_publish_errors_total
  - rules_save_seconds, rules_kafka_publish_seconds
  - rules_current_version, rules_last_update_unix_ts

****************************************************************************
8) Where it sits in the bigger picture
***************************************************************************
            +--------------------+
            |  rules_api (this)  |
            |  - owns YAML       |
            |  - versions/audits |
            |  - publishes Kafka |
            +----+-----------+---+
                 |           |
     (Redis DB=1)|           |(Kafka: rules.config.v1)
                 v           v
       +----------------+    +-------------------------+
       | rules:current  |    |  Consumers (optional)  |
       | (source of     |    |  - feature_updator     |
       |  truth YAML)   |    |  - risk_orchestrator   |
       +--------+-------+    +-----------+-------------+
                |                        |
                | (polls/caches)         | (listen & hot refresh)
                v                        v
        Apply thresholds/weights   Apply thresholds/weights
        → risk scores/decisions    → risk scores/decisions


*********************
🚀 API Endpoints
**********************
| Method  | Endpoint               | Purpose                        | Input| Output                    |
| ------- | -----------------------| -------------------------------| -|-------------------------------|
| `GET`   | `/healthz`             | Health check                   |  |`{status,profile, redis info}` |
| `GET`   | `/metrics`             | Prometheus metrics             | —| Text (Prometheus format)      |
| `GET`   | `/rules`               | Get current rules (JSON)       | —| JSON rules                    |
| `GET`   | `/rules/yaml`          | Get raw YAML view              | —| YAML text                     |
| `GET`   | `/rules/audit`         | Get recent rule change history | `limit` query param | JSON list  |
| `POST`  | `/rules`               | Replace full rule configuration | JSON or YAML  | `{ok, version}` |
| `PATCH` | `/rules`               | Apply partial updates | JSON or YAML patch      | `{ok, version}` |
| `POST`  | `/rules/reload`        | Re-publish current config to Kafka|— |`{ok, version, republished}`|
| `POST`  | `/rules/profile/{name}`|Apply built-in profile (`demo`/`strict`)| —|`{ok, version, profile}|

🧾 Example Rule YAML (stored in Redis)

version: 4
thresholds:
  amount_min: 40000
  z_amount: 3.0
  geo_velocity_kmph: 800
  device_change_ratio_7d: 0.4

weights:
  z_amount: 0.35
  geo_velocity: 0.25
  device_change: 0.15
  surge_5m: 0.25

cutoffs:
  alert: 0.7
  soft_block: 0.85
  hard_block: 0.93

dampening_min: 10


📤 Kafka Message Example
*********************************
topic: rules.config.v1
headers:
  content-type: application/x-yaml
  version: 4
payload:
  (YAML content of rules)
***********************************************
🧠 Redis Keys Summary
****************************************************
| Key             | Type                      | Purpose                            |
| --------------- | ------------------------- | ---------------------------------- |
| `rules:current` | String (YAML)             | Current active rule configuration  |
| `rules:audit`   | List (JSON)               | Change history log entries         |
| `rules:version` | Gauge metric (Prometheus) | Exposed as `rules_current_version` |

**************************
📈 Prometheus Metrics
*****************************
| Metric                                 | Description                                          |
| -------------------------------------- | ---------------------------------------------------- |
| `rules_updates_total`                  | Count of successful full updates (`POST /rules`)     |
| `rules_patches_total`                  | Count of successful partial updates (`PATCH /rules`) |
| `rules_profile_applied_total{profile}` | Count of applied profiles                            |
| `rules_save_seconds`                   | Latency to validate + save config                    |
| `rules_kafka_publish_seconds`          | Kafka publish latency                                |
| `rules_current_version`                | Gauge of latest version                              |
| `rules_last_update_unix_ts`            | Timestamp of last update                             |
| `rules_kafka_publish_errors_total`     | Failed Kafka publish attempts                        |

*******************************************
🧩 Environment Variables
******************************************
| Variable          | Description                               | Default           |
| ----------------- | ----------------------------------------- | ----------------- |
| `REDIS_HOST`      | Redis host                                | `redis`           |
| `REDIS_PORT`      | Redis port                                | `6379`            |
| `REDIS_DB_RULES`  | Redis DB index                            | `1`               |
| `RULES_KEY`       | Redis key for rules                       | `rules:current`   |
| `AUDIT_LIST`      | Redis list for audit                      | `rules:audit`     |
| `KAFKA_BOOTSTRAP` | Kafka broker                              | `kafka:9092`      |
| `RULES_TOPIC`     | Kafka topic for rule events               | `rules.config.v1` |
| `ENABLE_CORS`     | Enable CORS for UI                        | `1`               |
| `RULES_PROFILE`   | Initial seed profile (`strict` or `demo`) | `strict`          |

************************************************************************************************

🧪 Run Locally
🔧 Prerequisites

Docker & Docker Compose

Redis running on localhost:6379

Kafka broker available (e.g. via Docker)

*********************************************

▶️ Start service

cd serving/rules_api
uvicorn app:app --host 0.0.0.0 --port 9004 --reload
*****************************************
curl http://localhost:9004/healthz
curl http://localhost:9004/rules/yaml
curl -X POST http://localhost:9004/rules/profile/demo

*********************************************

🧠 Typical Workflow Summary
******************************************
1️⃣ Admin updates rules → POST /rules
2️⃣ Rules validated → Saved to Redis
3️⃣ Audit log updated (rules:audit)
4️⃣ New version published → Kafka topic
5️⃣ Feature Updator & Risk Orchestrator consume updates
6️⃣ Prometheus updates metrics for Grafana

**********************************************

🧭 Related Components
**************************
| Service              | Purpose                                        | Data Flow             |
| -------------------- | ---------------------------------------------- | --------------------- |
| `feature_updator`    | Loads latest YAML from Redis (DB=1)            | Reads `rules:current` |
| `risk_orchestrator`  | Listens for updates on Kafka `rules.config.v1` | Real-time reload      |
| `mlflow`             | Hosts model metadata for scoring               | Indirectly affected   |
| `grafana/prometheus` | Visualize metrics from `/metrics`              | Scrapes endpoint      |

*****************************************************************************************
serving/rules_api/
├── app.py              # Main FastAPI application
├── Dockerfile          # Container setup
├── requirements.txt    # Python dependencies
└── README.md           # (This file)
********************************************************************************************

rules_api.py-------The Story
********************************************************************************************
I magine your fraud system is a city, and rules_api is the Town Hall where the mayor posts the traffic rules everyone must follow. here’s the story, step by step.

the town wakes up (service starts)

town hall checks the bulletin board (redis).

if it’s empty, it pins a default set of rules (the “strict” or “demo” profile) so the city has something sensible to follow from minute one.

a new rule proposal arrives (you send POST/PATCH to /rules)

maybe you say: “raise the ‘soft block’ cutoff a little” or “weight geo-velocity more”.

town hall reads your proposal (json or yaml), makes sure it’s well-formed (no nonsense like negative thresholds), and assigns it a version number (like v7).

the rules are made official (save)

town hall writes the rules text to the bulletin board in one place everyone trusts (redis key rules:current).

it stamps the version (v7) and logs who asked for the change plus a timestamp in an audit log (so later you can see “who changed what, when”).

the city gets notified (publish)

immediately after pinning the rules on the board, town hall also announces the change over loudspeakers (publishes the yaml to a kafka topic like rules.config.v1).

any department listening (feature_updator, risk_orchestrator, dashboards) hears “new rules v7!” and can refresh quickly.

everyday life continues (services consume)

traffic cops (risk_orchestrator) and patrol cars (feature_updator) read the rules from the bulletin board and use them to decide: approve / alert / soft block / hard block.

because the rules are in one central place, everyone applies the same policy, consistently.

quick checks & status boards (health/metrics)

you can peek in and ask, “how’s town hall doing?” (/healthz).

there’s also a metrics screen (/metrics) counting how many updates happened, last update time, current version, etc.

show me the current poster (get rules)

want to see the rules exactly as they’re posted?

/rules shows a neat json version (easy to read).

/rules/yaml shows the raw yaml (exact text other services fetch).

repin without changes (reload)

if some departments missed the announcement, you can hit /rules/reload.

town hall re-announces the same version so everyone can sync up again.

switch to a preset (profiles)

need a fast “demo” or “strict” setup? /rules/profile/demo or /rules/profile/strict.

that replaces the poster with a known, bundled set and announces it.

paper trail (audit)

you can open the audit log (/rules/audit) and see entries like:

{ts: 1728700000, author: "alice", version: 7, diff_hint: "set_rules"}

this makes reviews and rollbacks straightforward.

that’s it: one place to set the rules, one place everyone reads from, and a loudspeaker to tell the city when things change.