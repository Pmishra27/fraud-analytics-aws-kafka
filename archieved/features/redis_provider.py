# features/redis_provider.py
import os
import redis.asyncio as aioredis

from typing import Dict, Any
from .provider import FeatureProvider

class RedisProvider(FeatureProvider):
    def __init__(self, url: str | None = None):
        self.url = url or os.getenv("REDIS_URL", "redis://localhost:6379/0")
        self.r = aioredis.from_url(self.url, decode_responses=True)

    async def fetch_online(self, keys: Dict[str, Any]) -> Dict[str, Any]:
        acct = keys["account_id"]
        w5m  = await self.r.hgetall(f"acct:{acct}:w5m")
        w1h  = await self.r.hgetall(f"acct:{acct}:w1h")
        w24h = await self.r.hgetall(f"acct:{acct}:w24h")
        merged = {**(w5m or {}), **(w1h or {}), **(w24h or {})}
        out = {}
        for k, v in merged.items():
            try:
                out[k] = int(v) if v.isdigit() else float(v)
            except Exception:
                out[k] = v
        # example aliases expected by rules.yaml
        if "cnt_txn" in (w5m or {}):  out["cnt_txn_5m"] = int((w5m or {}).get("cnt_txn", "0"))
        if "sum_amt" in (w1h or {}):  out["amount_sum_1h"] = float((w1h or {}).get("sum_amt", "0"))
        return out
