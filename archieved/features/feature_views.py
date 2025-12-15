# features/feature_views.py
from datetime import timedelta
from feast import Field, FeatureView
from feast.types import Int64, Float32
from entities import account
from sources import training_labeled

# Entity is assumed defined in entities.py:
# account = Entity(name="account_id", join_keys=["account_id"])

txn_stats_push = PushSource(
    name="txn_stats_push",        # 👈 must match FEAST_PUSH_NAME
    batch_source=None,            # optional, for backfills
)




# Classic FeatureView: single batch source only
txn_stats_1h = FeatureView(
    name="txn_stats_1h",
    entities=[account],
    ttl=timedelta(hours=6),
    schema=[
        Field(name="txn_count_1h", dtype=Int64),
        Field(name="txn_sum_1h", dtype=Float32),
        Field(name="zscore_amount", dtype=Float32),
        Field(name="acct_age_days", dtype=Int64),
        Field(name="device_diversity_7d", dtype=Int64),
    ],
    source=training_labeled,   # <-- ONLY this; no stream/batch args
    online=True,
    tags={"domain": "fraud"},
)
