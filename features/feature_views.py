# features/feature_views.py
from datetime import timedelta
from feast import FeatureView, PushSource, Field, FileSource
from feast.types import Int64, Float64
from entities import account  # Entity(name="account", join_keys=["account_id"])

# Batch source → your S3 parquet (event column is `event_ts`)
txn_stats_batch = FileSource(
    path="s3://fraud-analytics-bank-rangammishra-20250827070044/training/transactions_labeled_ts_entities.parquet",
    event_timestamp_column="event_ts",
)

# Stream push source paired with that batch source
txn_stats_push = PushSource(
    name="txn_stats_push",
    batch_source=txn_stats_batch,
)

# Online FeatureView (same features you compute in the updater)
txn_stats_1h = FeatureView(
    name="txn_stats_1h",
    entities=[account],             # Entity(name="account", join_keys=["account_id"])
    ttl=timedelta(hours=2),
    schema=[
        Field(name="txn_count_1h",         dtype=Int64),
        Field(name="txn_sum_1h",           dtype=Float64),
        Field(name="zscore_amount",        dtype=Float64),
        Field(name="acct_age_days",        dtype=Int64),
        Field(name="device_diversity_7d",  dtype=Int64),
    ],
    online=True,
    source=txn_stats_push,          # your Feast version expects `source=` here
)
