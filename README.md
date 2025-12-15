# Fraud Analytics Platform (AWS + Kafka) — Scaffold

This repository is a **production-grade scaffold** for a real-time + batch Fraud Analytics platform on **AWS** with **Apache Kafka (MSK)**. It includes:
- Infra-as-code (Terraform skeleton for VPC, MSK, S3, Redis/ElastiCache, ECR)
- Data contracts (Avro)
- Streaming simulation + placeholders
- Online inference service (FastAPI)
- Training pipeline (XGBoost + MLflow placeholders)
- Airflow DAGs (MWAA/self-hosted compatible)
- Monitoring stubs (Prometheus/Evidently)
- Mermaid diagrams (render on GitHub/VS Code)

> Render Mermaid locally with VS Code Markdown + Mermaid extension or view on GitHub.

---

## High-Level Flowchart

```mermaid
flowchart LR
  A[Channels: UPI / Card / NetBanking] --> B[API Gateway + WAF]
  B --> C[Scoring Service (FastAPI)]
  C --> D[Rules Engine]
  C --> E[ML Model (XGBoost via MLflow)]
  C --> F[Online Features (Redis/Feast)]
  C --> G[Graph Signals (Neo4j API)]
  C --> H{Decision + Reason Codes}
  H --> I[Case Mgmt / FRM]
  H --> J[Event Bus (Kafka)]
  J --> K[(Data Lake on S3)]
  K --> L[Airflow/Prefect]
  L --> M[Feature Build + Training (Spark/Feast)]
  M --> E
  E --> C
```

## High-Level Sequence (Real-time Scoring)

```mermaid
sequenceDiagram
  autonumber
  participant CH as Channel App
  participant AP as API Gateway
  participant SV as Scoring Service
  participant RS as Rules Engine
  participant FE as Feature Store (Redis)
  participant ML as ML Model (MLflow)
  participant GR as Graph Service
  participant EV as Kafka (MSK)
  participant CM as Case Mgmt

  CH->>AP: POST /score (txn payload)
  AP->>SV: Forward request
  SV->>FE: Fetch online features
  SV->>GR: Fetch graph features (cached)
  SV->>ML: Predict(score)
  SV->>RS: Apply rules & thresholds
  RS-->>SV: Decision + reason codes
  SV->>EV: Publish decision + telemetry
  SV->>CM: Create/update case (if needed)
  SV-->>AP: Decision (APPROVE/STEP_UP/DECLINE)
  AP-->>CH: Response
```

## Deep Flow (Streaming + Training + Serving)

```mermaid
flowchart TB
  subgraph Realtime Ingest
    P1[txn.payments.v1 (MSK)] -->|Schema: Avro| ETL1[Streaming ETL]
    P2[auth.login.v1 (MSK)] --> ETL1
    ETL1 --> S3[(S3 Data Lake)]
    ETL1 --> R1[(Redis Online Features)]
  end

  subgraph Offline/Batch
    S3 --> FE1[Feast Offline Feature Views]
    S3 --> LB[Label Builder (chargebacks)]
    LB --> TR[Training (XGBoost + MLflow)]
    FE1 --> TR
    TR --> REG[MLflow Registry]
  end

  subgraph Serving
    REG --> SVC[FastAPI Scoring Service]
    R1 --> SVC
    SVC --> RULES[Rules Engine YAML/OPA]
    SVC --> CM[Case Mgmt]
    SVC --> MSK2[(MSK decisions.v1)]
    SVC --> APIGW[API Gateway + WAF]
  end
```

## Deep Sequence (End-to-end Lifecycle)

```mermaid
sequenceDiagram
  autonumber
  participant Sim as Simulator
  participant MSK as Kafka (MSK)
  participant ETL as Streaming ETL
  participant S3 as S3 Data Lake
  participant AF as Airflow
  participant FS as Feast
  participant TR as Training (MLflow + XGBoost)
  participant REG as MLflow Registry
  participant SV as Scoring Service
  participant RD as Redis (Online)
  participant CM as Case Mgmt

  Sim->>MSK: produce txn.payments.v1
  MSK->>ETL: consume with schema validation
  ETL->>S3: append partitioned Parquet
  ETL->>RD: update online feature aggregates
  AF->>FS: materialize offline->online features
  AF->>TR: run training pipeline with labels
  TR->>REG: register model (Staging/Prod)
  SV->>REG: load Production model on start
  CH: Client txn arrives
  CH->>SV: /score (payload)
  SV->>RD: read features
  SV->>SV: assemble feature vector
  SV->>SV: score(model) + apply thresholds
  SV->>CM: create/update case (if risk high)
  SV->>MSK: publish decision + telemetry
```

---

## Quickstart (Local, partial)

```bash
# Python env
python -m venv .venv && source .venv/bin/activate  # Windows: .venv\Scripts\activate
pip install -r requirements.txt

# Run scoring service (dev)
uvicorn serving.app:app --reload --port 8080

# Produce simulated payments
python simulation/send_payments.py
```

---

## Notes

- Terraform is a **skeleton**: fill variables and extend modules to your org’s standards.
- Airflow DAGs are minimal and MWAA-compatible (also run locally).
- Feast is optional; you can replace with custom Redis writers.
- All secrets should come from **AWS Secrets Manager** in real deployments.
