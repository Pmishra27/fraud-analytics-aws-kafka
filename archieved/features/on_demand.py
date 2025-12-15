# feature_repo_feast/on_demand.py
from feast import on_demand_feature_view, RequestSource, Field
from feast.types import Float32
import pandas as pd

request = RequestSource(name="req", schema={"amount": Float32})

@on_demand_feature_view(
    sources=["txn_stats_1h", request],
    schema=[Field(name="amount_to_mean_ratio", dtype=Float32)]
)
def txn_ratios(df: pd.DataFrame) -> pd.DataFrame:
    # Example: if mean ~ txn_sum_1h/txn_count_1h
    mean = (df["txn_sum_1h"] / df["txn_count_1h"].clip(lower=1)).fillna(0)
    return pd.DataFrame({"amount_to_mean_ratio": (df["amount"] / mean.replace(0,1)).fillna(0)})
