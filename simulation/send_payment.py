#!/usr/bin/env python3
# simulation/send_payment.py
import os, time, uuid, random, json, signal, sys, argparse
from pathlib import Path
from typing import Optional, Dict, Any, List, Tuple

from faker import Faker
from confluent_kafka import Producer
from fastavro import parse_schema, validation

def parse_args():
    p = argparse.ArgumentParser(
        description="Payments stream simulator (JSON, graph-friendly, with risk injection)"
    )
    # Kafka
    p.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:9092"))
    p.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "txn.payments.v1"))
    # Rate
    p.add_argument("--rate", type=float, default=float(os.getenv("RATE", "50")))
    p.add_argument("--limit", type=int, default=int(os.getenv("LIMIT", "0")))
    p.add_argument("--seed", type=int, default=None)

    # Overrides
    p.add_argument("--amount", type=float)
    p.add_argument("--account-id")
    p.add_argument("--txn-id")
    p.add_argument("--currency", default="INR")
    p.add_argument("--channel", choices=["UPI", "CARD", "NETBANKING", "WALLET"], default=None)
    p.add_argument("--merchant-id", default=None)

    # Legacy random flags
    p.add_argument("--geo-velocity", type=float, default=None)
    p.add_argument("--device-change", type=float, default=None)
    p.add_argument("--flag-pct", type=float, default=20.0)

    # Avro validation
    p.add_argument("--schema-path", default=None)
    p.add_argument("--no-validate", action="store_true")

    # Graph richness
    p.add_argument("--accounts", type=int, default=40)
    p.add_argument("--devices", type=int, default=12)
    p.add_argument("--ips", type=int, default=10)
    p.add_argument("--merchants-pool", type=int, default=10)
    p.add_argument("--cards", type=int, default=30)
    p.add_argument("--reuse-pct", type=float, default=0.6)
    p.add_argument("--p2p-pct", type=float, default=0.35)
    p.add_argument("--score-low", type=float, default=0.03)
    p.add_argument("--score-high", type=float, default=0.99)

    # WALLET allowed only if asked (Avro enum)
    p.add_argument("--allow-wallet", action="store_true")

    # Risk injection
    p.add_argument("--force-risk-pct", type=float, default=30.0,
                   help="Percent of events forced to high-risk")
    p.add_argument("--block-pct", type=float, default=50.0,
                   help="Among forced high-risk, percent that become BLOCK")

    # NEW: deterministic decision thresholds (used for every event)
    p.add_argument("--alert-score", type=float, default=0.70)
    p.add_argument("--block-score", type=float, default=0.85)

    # Optional hard signal thresholds for deterministic decision
    p.add_argument("--block-geo-kmph", type=float, default=1200.0)
    p.add_argument("--alert-geo-kmph", type=float, default=800.0)
    p.add_argument("--block-dev-change", type=float, default=0.85)
    p.add_argument("--alert-dev-change", type=float, default=0.55)

    return p.parse_args()

# ---------------- Avro helpers ----------------
def load_schema(path: Optional[str]) -> Optional[Dict[str, Any]]:
    if path is None:
        path = (Path(__file__).resolve().parent.parent /
                "data_contracts" / "avro" / "payment_v1.avsc")
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as e:
        print(f"[WARN] Could not load Avro schema at {path}: {e}", file=sys.stderr)
        return None

def subset_for_schema(evt: Dict[str, Any], schema: Dict[str, Any]) -> Dict[str, Any]:
    names = {f["name"] for f in schema.get("fields", [])}
    return {k: v for k, v in evt.items() if k in names}

# ---------------- Generators ----------------
fake = Faker()
SCHEMA_CHANNELS = ["UPI", "CARD", "NETBANKING"]

def bounded_amount(flag_pct: float, fixed: float | None) -> Tuple[float, float]:
    if fixed is not None:
        amt = float(fixed)
        score = max(0.01, min(0.99, amt / 20000.0))
        return round(amt, 2), round(score, 3)
    if random.random() < (flag_pct / 100.0):
        amt = round(random.uniform(3500, 18000), 2)
        score = round(random.uniform(0.80, 0.99), 3)
    else:
        amt = round(random.uniform(300, 2500), 2)
        score = round(random.uniform(0.05, 0.65), 3)
    return amt, score

def clamp(v: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, v))

def choose_with_reuse(pool: List[str], reuse_pct: float, sticky: Dict[str, str], account_id: str) -> str:
    if account_id in sticky and random.random() < reuse_pct:
        return sticky[account_id]
    val = random.choice(pool)
    sticky[account_id] = val
    return val

def maybe_counterparty(accounts_pool: List[str], src: str, p2p_pct: float) -> Optional[str]:
    if random.random() > p2p_pct or len(accounts_pool) < 2:
        return None
    while True:
        cp = random.choice(accounts_pool)
        if cp != src:
            return cp

def force_high_risk_event(ev: Dict[str, Any], block_pct: float) -> Dict[str, Any]:
    ev["geo_velocity_kmph"] = round(random.uniform(1100, 1500), 2)
    ev["device_change_ratio_7d"] = round(random.uniform(0.80, 1.00), 3)
    decision = "BLOCK" if random.random() < (block_pct / 100.0) else "ALERT"
    ev["decision"] = decision
    ev["labels"] = list(sorted(set((ev.get("labels") or []) + ["high_risk"] + (["soft_block"] if decision == "BLOCK" else []))))
    model = ev.get("model") or {}
    model["score"] = max(model.get("score", 0.0), round(random.uniform(0.82, 0.98), 3))
    model["version"] = model.get("version", "xgb-prod-1")
    ev["model"] = model
    return ev

# -------- NEW: deterministic decision fallback --------
def compute_decision(ev: Dict[str, Any], a) -> Tuple[str, List[str]]:
    score = float(ev.get("model", {}).get("score") or 0.0)
    gv    = float(ev.get("geo_velocity_kmph") or 0.0)
    dcr   = float(ev.get("device_change_ratio_7d") or 0.0)

    # Strong signals or high score -> BLOCK
    if score >= a.block_score or gv >= a.block_geo_kmph or dcr >= a.block_dev_change:
        return "BLOCK", ["high_risk", "soft_block"]
    # Medium risk -> ALERT
    if score >= a.alert_score or gv >= a.alert_geo_kmph or dcr >= a.alert_dev_change:
        return "ALERT", ["high_risk"]
    return "APPROVE", []

# ---------------- Main ----------------
def main():
    args = parse_args()
    if args.seed is not None:
        random.seed(args.seed)

    parsed = None
    schema = None
    if not args.no_validate:
        schema = load_schema(args.schema_path)
        if schema:
            try:
                parsed = parse_schema(schema)
            except Exception as e:
                print(f"[WARN] Failed to parse Avro schema, disabling validation: {e}", file=sys.stderr)
                parsed = None

    # Pools
    accounts = [args.account_id] if args.account_id else [str(uuid.uuid4())[:8] for _ in range(max(1, args.accounts))]
    devices  = [f"d:{str(uuid.uuid4())[:10]}" for _ in range(max(1, args.devices))]
    ips      = [fake.ipv4_public() for _ in range(max(1, args.ips))]
    cards    = [f"c:{str(uuid.uuid4())[:12]}" for _ in range(max(1, args.cards))]
    merchants = [args.merchant_id] if args.merchant_id else [f"m:{str(uuid.uuid4())[:6]}" for _ in range(max(1, args.merchants_pool))]

    sticky_device: Dict[str, str] = {}
    sticky_ip: Dict[str, str] = {}
    sticky_card: Dict[str, str] = {}

    channel_pool = SCHEMA_CHANNELS.copy()
    weights = [0.55, 0.30, 0.15]
    if args.allow_wallet:
        channel_pool.append("WALLET")
        weights = [0.55, 0.30, 0.12, 0.03]

    sleep_s = 1.0 / max(1e-9, args.rate)
    producer = Producer({"bootstrap.servers": args.bootstrap})

    stop = False
    def _sig(*_): nonlocal stop; stop = True
    signal.signal(signal.SIGINT, _sig)
    signal.signal(signal.SIGTERM, _sig)

    print(f"Producing to {args.topic} on {args.bootstrap} (rate={args.rate}/s, limit={args.limit or '∞'}) ... Ctrl+C to stop")

    sent = 0
    try:
        while not stop and (args.limit == 0 or sent < args.limit):
            aid = accounts[0] if args.account_id else random.choice(accounts)
            dev = choose_with_reuse(devices, args.reuse_pct, sticky_device, aid)
            ip  = choose_with_reuse(ips, args.reuse_pct, sticky_ip, aid)
            card= choose_with_reuse(cards, args.reuse_pct * 0.7, sticky_card, aid)
            merch = merchants[0] if args.merchant_id else random.choice(merchants)
            ch = args.channel if args.channel else random.choices(channel_pool, weights=weights, k=1)[0]

            amount, score = bounded_amount(args.flag_pct, args.amount)
            score = clamp(score, args.score_low, args.score_high)
            cp = maybe_counterparty(accounts, aid, args.p2p_pct)

            ev: Dict[str, Any] = {
                "txn_id": args.txn_id or str(uuid.uuid4()),
                "account_id": aid,
                "amount": amount,
                "currency": args.currency or "INR",
                "channel": ch,
                "merchant_id": merch,
                "txn_ts": int(time.time() * 1000),
                "ip": ip,
                "device_id": dev,
                "geo_country": random.choice(["IN", "IN", "IN", "US", "GB", "SG"]),
                "card_id": card,
                "counterparty_account_id": cp,
                "model": {"score": score, "version": "xgb-prod-1"},
                "geo": {"lat": round(random.uniform(8.0, 28.0), 4), "lon": round(random.uniform(68.0, 88.0), 4)},
                "velocity": {
                    "txn_count_1h_hint": random.randint(1, 8),
                    "device_change": bool(args.device_change or random.random() < 0.2),
                    "ip_change": random.random() < 0.25,
                },
                "decision": None,
                "labels": [],
                "source": "simulator.rich.v2",
            }

            # legacy random flags
            if args.geo_velocity is not None:
                ev["geo_velocity_kmph"] = float(args.geo_velocity)
            elif random.random() < (args.flag_pct / 100.0):
                ev["geo_velocity_kmph"] = round(random.uniform(900, 1400), 2)

            if args.device_change is not None:
                ev["device_change_ratio_7d"] = float(args.device_change)
            elif random.random() < (args.flag_pct / 100.0):
                ev["device_change_ratio_7d"] = round(random.uniform(0.45, 0.9), 3)

            # Forced risky slice
            if random.random() < (args.force_risk_pct / 100.0):
                ev = force_high_risk_event(ev, args.block_pct)

            # Deterministic decision for ALL events (fill if missing / override APPROVE/ALERT when forced not used)
            if ev.get("decision") not in {"ALERT", "BLOCK"}:
                decision, labels = compute_decision(ev, args)
                ev["decision"] = decision
                ev["labels"] = list(sorted(set((ev.get("labels") or []) + labels)))

            # Avro subset validation
            if not args.no_validate and schema:
                try:
                    parsed = parse_schema(schema) if isinstance(schema, dict) else None
                    if parsed:
                        validation.validate(subset_for_schema(ev, schema), parsed)
                except Exception as e:
                    print(f"[SCHEMA VIOLATION] {e} :: {ev}", file=sys.stderr)
                    time.sleep(sleep_s); continue

            producer.produce(args.topic, key=ev["account_id"].encode("utf-8"),
                             value=json.dumps(ev).encode("utf-8"))
            producer.poll(0)
            sent += 1
            time.sleep(sleep_s)
    finally:
        print("\nFlushing producer ...")
        producer.flush(10)
        print(f"Done. Sent ~{sent} events.")

if __name__ == "__main__":
    main()
