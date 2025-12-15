# features/redis_json_provider.py
from typing import Dict, Any, Optional
import os, json
import redis
from .provider import FeatureProvider

class RedisJsonProvider(FeatureProvider):
    """
    Reads your existing JSON blob at:
      key = f"account_txn_stats:{account_id}"
    and returns it as a dict (with sane defaults if missing).
    """
    def __init__(self,
                 host: Optional[str] = None,
                 port: Optional[int] = None,
                 db: int = 0):
        host = host or os.getenv("REDIS_HOST", "127.0.0.1")
        port = int(port or os.getenv("REDIS_PORT", "6379"))
        self.r = redis.Redis(host=host, port=port, db=db)

    def fetch_online(self, keys: Dict[str, Any]) -> Dict[str, Any]:
        account_id = keys["account_id"]
        key = f"account_txn_stats:{account_id}"
        try:
            raw = self.r.get(key)
            if raw:
                return json.loads(raw)
        except Exception:
            pass
        # sane defaults
        return {"txn_count_1h": 0, "txn_sum_1h": 0.0, "zscore_amount": 0.0}
