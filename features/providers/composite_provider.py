# features/composite_provider.py
from typing import Dict, Any, List
from .provider import FeatureProvider

class CompositeProvider(FeatureProvider):
    """
    Merge providers in order; later providers win on key collisions.
    Example:
        CompositeProvider([RedisJsonProvider(), FeastProvider(...)])
    """
    def __init__(self, providers: List[FeatureProvider]):
        if not providers:
            raise ValueError("CompositeProvider needs at least one provider")
        self.providers = providers

    def fetch_online(self, keys: Dict[str, Any]) -> Dict[str, Any]:
        merged: Dict[str, Any] = {}
        for p in self.providers:
            try:
                merged.update(p.fetch_online(keys) or {})
            except Exception:
                # Defensive: keep going even if one provider fails
                pass
        merged.pop("account_id", None)
        return merged
