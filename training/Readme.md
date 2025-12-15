                             ┌────────────────────────────────────────────────┐
                             │                DATA SOURCES                    │
                             │  a) Live Kafka: txn.payments.v1               │
                             │  b) Simulator: simulation/send_payment.py      │
                             └───────────────┬────────────────────────────────┘
                                             │ JSON events
                                             ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│               ONLINE ENRICHMENT & RAW DATA LAKE (STREAM)                    │
│  feature_updator.py                                                          │
│   • Updates Redis online features (1h rollups, z-score, device HLL, age)    │
│   • (Optionally) pushes features to Feast                                   │
│   • Writes RAW NDJSON.GZ to S3/local:                                        │
│       s3://<bucket>/<RAW_PREFIX>/dt=YYYY-MM-DD/hour=HH/part-*.json.gz       │
└───────────────────────────────┬──────────────────────────────────────────────┘
                                │ gz JSON lines (partitioned)
                                │
                   ┌────────────┴─────────────────────────┐
                   │                                       │
                   ▼                                       ▼
      (A) BUILD FROM RAW S3/LOCAL                 (B) DIRECT SIMULATED TRAINING SET
      ──────────────────────────                   ────────────────────────────────
  training/build_training.py                       training/simulate_training_dataset.py
  or training/tools/build_training_from_s3.py      • Generates labeled/tabular data from scratch
  or training/build_training_local.py              • Outputs Parquet (default) or CSV
  • Reads part-*.json.gz                           • Good for cold-start experiments
  • Parses/repairs timestamps
  • Engineers features to match online serving:
      amount, txn_count_1h, txn_sum_1h,
      zscore_amount, acct_age_days, device_diversity_7d
  • Heuristic/ground-truth labeling if needed
  • Writes Parquet training set
                   │                                       │
                   └────────────┬──────────────────────────┘
                                │
                                ▼
                 ┌──────────────────────────────────────────┐
                 │      VERIFY & QUICK PREVIEW (OFFLINE)    │
                 │  training/verify_training.py             │
                 │     – sanity check schema & ranges       │
                 │  training/quick_csv.py                   │
                 │     – sample/slice to CSV/CSV.GZ         │
                 └───────────────┬──────────────────────────┘
                                 │ Parquet (and optional CSV)
                                 ▼
                 ┌──────────────────────────────────────────┐
                 │           MODEL TRAINING (MLflow)        │
                 │  (trigger via Airflow DAG)               │
                 │  • Load Parquet → split → train          │
                 │  • Log params/metrics/artifacts to MLflow│
                 │  • Save model + signature + conda/env    │
                 └───────────────┬──────────────────────────┘
                                 │ MLflow Run + Model Artifact
                                 ▼
                 ┌──────────────────────────────────────────┐
                 │     EVALUATION & EXPLANATIONS (SHAP)     │
                 │  • Compute metrics on holdout            │
                 │  • Compute SHAP values/plots             │
                 │  • Log explainability artifacts to MLflow│
                 └───────────────┬──────────────────────────┘
                                 │ Promote best run
                                 ▼
                 ┌──────────────────────────────────────────┐
                 │        MODEL REGISTRY (MLflow)           │
                 │  • Register → “Staging” / “Production”   │
                 │  • Optionally A/B or shadow candidates   │
                 └───────────────┬──────────────────────────┘
                                 │ Production model URI (e.g., models:/fraud_xgb_model/Production)
                                 ▼
                 ┌──────────────────────────────────────────┐
                 │        ONLINE INFERENCE INTEGRATION      │
                 │  risk_orchestrator (or serving service)  │
                 │  • Load model by URI                     │
                 │  • Score events + combine with rules     │
                 │  • Emit decisions + telemetry            │
                 └──────────────────────────────────────────┘




#*********************************************************************************************************
Step1--Creating Training data-Using Training Data Simulator Script for training ML model-The Schema /Feature must match with live online
       feature genrated by feature_producer on live streaming data so that offline model prediction with train data in sync with online features

       python3 training/simulate_training_dataset.py --rows 3000 --out data/simulated_training.parquet
       
       Output----->[simulate] ✅ wrote 3,000 rows → data/simulated_training.parquet

step2--Quick Sanity Check
        python3 - <<'PY'
        import pandas as pd
        df = pd.read_parquet("data/simulated_training.parquet")
        print(df.head(3))
        print("\nRows:", len(df))
        print("\nLabel balance:\n", df["label"].value_counts(normalize=True).round(3))
        print("\nFeature summary:\n", df[["amount","txn_count_1h","txn_sum_1h","zscore_amount","acct_age_days","device_diversity_7d"]].describe())
        PY
        *******
        Output:
        *******

             amount  txn_count_1h  txn_sum_1h  ...  label                            event_ts    account_id
0  4473.19             1     4473.19  ...      0 2025-01-14 00:20:16.149923164+00:00  a:0019d1b3e1
1  3068.42             1     3068.42  ...      1 2025-01-10 05:27:41.076252250+00:00  a:0039b6fb94
2  6126.00             1     6126.00  ...      0 2025-01-13 21:06:01.447323308+00:00  a:0039b6fb94

[3 rows x 9 columns]

Rows: 3000

Label balance:
 label
0    0.916
1    0.084
Name: proportion, dtype: float64

Feature summary:
               amount  txn_count_1h     txn_sum_1h  zscore_amount  acct_age_days  device_diversity_7d
count    3000.000000   3000.000000    3000.000000    3000.000000    3000.000000          3000.000000
mean    11119.411193      1.004000   11127.980860       0.000000       2.537252             1.600667
std     28547.717013      0.063129   28545.477822       1.000167       3.525561             0.821030
min        50.000000      1.000000      50.000000      -0.387816       0.000000             1.000000
25%      1254.355000      1.000000    1256.697500      -0.345621       0.000000             1.000000
50%      2203.420000      1.000000    2207.805000      -0.312371       0.000000             1.000000
75%      3832.080000      1.000000    3846.395000      -0.255311       4.662750             2.000000
max    156423.450000      2.000000  156423.450000       5.090714      13.366000             6.000000
ranga
Step3:--Quick CSV eyeballing
    
        python3 training/simulate_training_dataset.py \
        --rows 3000 \
        --out data/simulated_training.parquet \
        --csv-out data/simulated_training.csv \
        --head 5

        ******
        output
        ******
        rangammishra@DESKTOP-CPUD327:/mnt/c/Users/Hp/Preplaced/Fraud-Analytics-Bank/fraud-analytics-aws-kafka$ python3 training/simulate_training_dataset.py   --rows 3000   --out data/simulated_training.parquet   --csv-out data/simulated_training.csv   --head 5
        [simulate] ✅ wrote 3,000 rows → data/simulated_training.parquet
        [simulate] 📝 CSV preview → data/simulated_training.csv
                amount  txn_count_1h  txn_sum_1h  ...  label                            event_ts    account_id
        2776   4473.19             1     4473.19  ...      0 2025-01-14 00:20:16.149923164+00:00  a:0019d1b3e1
        1957   3068.42             1     3068.42  ...      1 2025-01-10 05:27:41.076252250+00:00  a:0039b6fb94
        2746   6126.00             1     6126.00  ...      0 2025-01-13 21:06:01.447323308+00:00  a:0039b6fb94
        1480    341.89             1      341.89  ...      0 2025-01-08 02:09:28.154856665+00:00  a:008e635d42
        1705  74385.92             1    74385.92  ...      1 2025-01-09 00:39:02.875747910+00:00  a:008e635d42

        [5 rows x 9 columns]
        

step4:Upload to S3 for the training pipeline
        
        aws s3 cp data/simulated_training.parquet \
        s3://<YOUR_BUCKET>/training/transactions_labeled_ts.parquet

        YOUR_BUCKET=fraud-analytics-bank-rangammishra-20250827070044

        aws s3 cp data/simulated_training.parquet \
        s3://fraud-analytics-bank-rangammishra-20250827070044/training/transactions_labeled_ts.parquet

        rangammishra@DESKTOP-CPUD327:/mnt/c/Users/Hp/Preplaced/Fraud-Analytics-Bank/fraud-analytics-aws-kafka$ aws s3 cp data/simulated_training.parquet s3://fraud-analytics-bank-rangammishra-20250827070044/training/transactions_labeled_ts.parquet 
        upload: data/simulated_training.parquet to s3://fraud-analytics-bank-rangammishra-20250827070044/training/transactions_labeled_ts.parquet
        
        ********
        Verify s3
        ********

        rangammishra@DESKTOP-CPUD327:/mnt/c/Users/Hp/Preplaced/Fraud-Analytics-Bank/fraud-analytics-aws-kafka$ aws s3 ls s3://fr
        aud-analytics-bank-rangammishra-20250827070044/training/transactions_labeled_ts.parquet
        2025-10-02 06:00:04     116775 transactions_labeled_ts.parquet
        rangammishra@DESKTOP-CPUD327:/mnt/c/Users/Hp/Preplaced/Fraud-Analytics-Bank/fraud-analytics-aws-kafka$

step5-

python3 training/train_baseline_model.py \
  --data data/simulated_training.parquet \
  --experiment fraud_baselines \
  --model-name fraud_xgb_model \
  --register --stage Production







