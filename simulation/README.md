Perfect! Here's an updated **README.md** for `send_payment.py` with a simple **ASCII diagram** showing the flow from the simulator to downstream processing:

---

# `send_payment.py` - Payment Stream Simulator

`send_payment.py` is a **transaction simulation script** designed to generate synthetic payment events for testing fraud analytics pipelines. It produces realistic transaction data in JSON format, optionally validates them against an Avro schema, and sends them to a **Kafka topic**. It also supports **risk injection** to simulate high-risk and fraudulent transactions.

---

## **Features**

* Generate realistic payment transactions for multiple accounts, devices, cards, IPs, and merchants.
* Randomly inject risky or high-value transactions for testing fraud detection systems.
* Supports **P2P transactions**, geo-location velocity, and device-change simulations.
* Sends transactions to a **Kafka topic** in real-time.
* Optional **Avro schema validation** for format correctness.
* Deterministic fraud decision based on thresholds (`APPROVE`, `ALERT`, `BLOCK`).
* Configurable transaction rate and limit.
* Customizable via command-line arguments or environment variables.

---

## **Requirements**

* Python 3.8+
* Dependencies (install via `pip install -r requirements.txt`):

  * `faker`
  * `confluent_kafka`
  * `fastavro`
* Running Kafka cluster

---

## **Usage**

```bash
python simulation/send_payment.py [OPTIONS]
```

### **Common Options**

| Option             | Description                                        | Default           |
| ------------------ | -------------------------------------------------- | ----------------- |
| `--bootstrap`      | Kafka bootstrap server                             | `127.0.0.1:9092`  |
| `--topic`          | Kafka topic to publish transactions                | `txn.payments.v1` |
| `--rate`           | Transactions per second                            | 50                |
| `--limit`          | Max number of transactions to send (0 = unlimited) | 0                 |
| `--seed`           | Random seed for reproducibility                    | None              |
| `--amount`         | Fixed transaction amount                           | None              |
| `--account-id`     | Fixed account ID                                   | Random            |
| `--currency`       | Currency code                                      | INR               |
| `--channel`        | Payment channel (UPI/CARD/NETBANKING/WALLET)       | Random            |
| `--merchant-id`    | Fixed merchant ID                                  | Random            |
| `--force-risk-pct` | % of events forced to high-risk                    | 30                |
| `--block-pct`      | % of forced high-risk events blocked               | 50                |
| `--alert-score`    | Score threshold for ALERT                          | 0.70              |
| `--block-score`    | Score threshold for BLOCK                          | 0.85              |

For full list of options:

```bash
python simulation/send_payment.py --help
```

---

## **Example Usage**

1. **Send 100 transactions at 10 TPS:**

```bash
python simulation/send_payment.py --rate 10 --limit 100
```

2. **Send transactions for a specific account with forced risk:**

```bash
python simulation/send_payment.py --account-id 1234 --force-risk-pct 50
```

3. **Use a custom Kafka topic and bootstrap server:**

```bash
python simulation/send_payment.py --bootstrap localhost:9092 --topic test.payments
```

---

## **How It Works**

1. Parse command-line arguments.
2. Load Avro schema (optional) for validation.
3. Create pools of accounts, devices, IPs, cards, and merchants.
4. Loop:

   * Generate a transaction with random or specified attributes.
   * Compute fraud risk score.
   * Apply deterministic decision thresholds (`APPROVE`, `ALERT`, `BLOCK`).
   * Optionally validate with Avro schema.
   * Publish the transaction to Kafka.
5. Continue until the stop signal is received or transaction limit is reached.
6. Flush remaining Kafka messages and exit.

---

## **Flow Diagram**

```
+-----------------------+
| send_payment.py       |
| (Transaction Simulator)|
+-----------+-----------+
            |
            v
+-----------------------+
| Kafka Topic           |
| (e.g., txn.payments.v1)|
+-----------+-----------+
            |
            v
+-----------------------+
| Streaming / Feature   |
| Updator Scripts       |
+-----------+-----------+
            |
            v
+-----------------------+
| Fraud Detection Model |
| (ML + Rules Engine)   |
+-----------+-----------+
            |
            v
+-----------------------+
| Alerts & Dashboards   |
| (Grafana, Neo4j, UI) |
+-----------------------+
```

**Explanation:**

1. `send_payment.py` produces transactions → Kafka.
2. Streaming scripts consume events, compute features.
3. ML model + rules engine assess risk.
4. High-risk transactions trigger alerts on dashboards.

---

Do you want me to also create a **PlantUML version** of this diagram so you can render it in VS Code?
