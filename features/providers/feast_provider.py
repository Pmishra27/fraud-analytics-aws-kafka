from typing import Dict, Any, Optional, List
import os

from feast import FeatureStore
from .provider import FeatureProvider

class FeastProvider(FeatureProvider):
    """
    Thin adapter around Feast online retrieval.
    Default features match your txn_stats_1h FeatureView.
    """
    def __init__(self, repo_path: Optional[str] = None, features: Optional[List[str]] = None):
        # Default to the local Feast repo folder (where feature_store.yaml lives)
        self.repo_path = repo_path or os.getenv("FEAST_REPO_PATH", "features")
        self.store = FeatureStore(repo_path=self.repo_path)
        self.features = features or [
            "txn_stats_1h:txn_count_1h",
            "txn_stats_1h:txn_sum_1h",
            "txn_stats_1h:zscore_amount",
            "txn_stats_1h:acct_age_days",
            "txn_stats_1h:device_diversity_7d",
        ]

    def fetch_online(self, keys: Dict[str, Any]) -> Dict[str, Any]:
        acct = keys.get("account_id")
        if not acct:
            return {}

        res = self.store.get_online_features(
            features=self.features,
            entity_rows=[{"account_id": str(acct)}],
        ).to_dict()

        # Flatten Feast's list outputs into scalars; drop the FV prefix in keys
        flat: Dict[str, Any] = {}
        for k, v in res.items():
            # Ignore entity keys like 'account_id'
            if k == "account_id" or k.endswith(":account_id"):
                continue    
            name = k.split(":")[-1]
            flat[name] = (v[0] if isinstance(v, list) and v else v)
        return flat