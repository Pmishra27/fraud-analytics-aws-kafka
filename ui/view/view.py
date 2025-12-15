# ui/view.py
import os, json, tempfile
from pathlib import Path
from typing import Dict, Any, List, Optional, Tuple

import streamlit as st
from dotenv import load_dotenv
from neo4j import GraphDatabase
from pyvis.network import Network
import pandas as pd

from sqlalchemy import create_engine, text
import redis

# Optional Feast
USE_FEAST = os.getenv("USE_FEAST", "false").lower() == "true"
if USE_FEAST:
    from feast import FeatureStore

load_dotenv()

# ---------- helpers for robust env parsing ----------
def env_str(name: str, default: str) -> str:
    v = os.getenv(name)
    if v is None or v.strip() == "":
        return default
    return v

def env_int(name: str, default: int) -> int:
    v = os.getenv(name)
    try:
        return int(v) if v not in (None, "", " ") else default
    except Exception:
        return default

# ------------------ ENV ------------------
NEO4J_URI = env_str("NEO4J_URI", "bolt://neo4j:7687")
NEO4J_USER = env_str("NEO4J_USER", "neo4j")
NEO4J_PASSWORD = env_str("NEO4J_PASSWORD", "neo4j")

POSTGRES_DSN = env_str("POSTGRES_DSN", "")
CHECK_PG = env_str("CHECK_PG", "true").lower() == "true"

REDIS_HOST = env_str("REDIS_HOST", "redis")
REDIS_PORT = env_int("REDIS_PORT", 6379)
REDIS_DB = env_int("REDIS_DB", 0)
REDIS_PREFIX = env_str("REDIS_FEATURE_KEY_PREFIX", "account_txn_stats:")

FEAST_REPO_PATH = env_str("FEAST_REPO_PATH", "./features")

# ------------------ CLIENTS ------------------
@st.cache_resource
def neo4j_driver():
    return GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASSWORD))

@st.cache_resource
def pg_engine():
    if not POSTGRES_DSN:
        return None
    return create_engine(POSTGRES_DSN, pool_pre_ping=True)

@st.cache_resource
def redis_client():
    return redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB, decode_responses=True)

@st.cache_resource
def feast_store():
    if USE_FEAST:
        return FeatureStore(repo_path=FEAST_REPO_PATH)
    return None

# ------------------ DATA HELPERS ------------------
def check_registration(account_id: str) -> Dict[str, Any]:
    if not CHECK_PG:
        return {"registered": True, "status": "Unknown"}
    eng = pg_engine()
    if eng is None:
        return {"registered": False, "status": "PG not configured"}
    with eng.connect() as conn:
        row = conn.execute(
            text("SELECT status, registered_at FROM core.dim_account WHERE account_id = :id"),
            {"id": account_id}
        ).first()
    if row:
        status, registered_at = row
        return {"registered": True, "status": status, "registered_at": registered_at}
    return {"registered": False, "status": "Not Found"}

def get_online_features_redis(account_id: str) -> Dict[str, Any]:
    r = redis_client()
    key = f"{REDIS_PREFIX}{account_id}"
    raw = r.get(key)
    if not raw:
        return {}
    try:
        return json.loads(raw)
    except Exception:
        return {"raw": raw}

def get_online_features_feast(account_id: str) -> Dict[str, Any]:
    fs = feast_store()
    if not fs:
        return {}
    fv = fs.list_feature_views()[0]
    feats = [f"{fv.name}:{f.name}" for f in fv.features]
    row = {"account_id": account_id}
    return fs.get_online_features(features=feats, entity_rows=[row]).to_dict()

# ------------------ GRAPH FETCHERS (explicit) ------------------
def fetch_account_bundle(account_id: str, tx_limit: int = 50) -> Optional[Dict[str, Any]]:
    """
    Returns a dict with account, transactions, devices, ips, and peer accounts
    sharing those devices/IPs.
    """
    drv = neo4j_driver()
    q = """
    MATCH (a:Account {account_id:$id})
    // latest N txns
    OPTIONAL MATCH (a)-[:MADE]->(t:Transaction)
    WITH a, t ORDER BY t.ts DESC
    WITH a, collect(t)[..$tx_limit] AS txns

    // devices & ips for the focal account
    OPTIONAL MATCH (a)-[:USES_DEVICE]->(d:Device)
    OPTIONAL MATCH (a)-[:SEEN_AT_IP]->(ip:Ip)
    WITH a, txns, collect(DISTINCT d) AS devices, collect(DISTINCT ip) AS ips

    // peers via devices
    OPTIONAL MATCH (peer1:Account)-[:USES_DEVICE]->(d)
    WHERE peer1 <> a
    WITH a, txns, devices, ips, collect(DISTINCT peer1) AS device_peers

    // peers via ips
    OPTIONAL MATCH (peer2:Account)-[:SEEN_AT_IP]->(ip)
    WHERE peer2 <> a
    RETURN a, txns, devices, ips, device_peers, collect(DISTINCT peer2) AS ip_peers
    """
    with drv.session() as s:
        rec = s.run(q, id=account_id, tx_limit=tx_limit).single()
        if not rec:
            return None
        return {
            "account": rec["a"],
            "txns": [t for t in rec["txns"] or []],
            "devices": [d for d in rec["devices"] or []],
            "ips": [i for i in rec["ips"] or []],
            "device_peers": [p for p in rec["device_peers"] or []],
            "ip_peers": [p for p in rec["ip_peers"] or []],
        }

def fetch_fanout_summaries(account_id: str, top_k: int = 10) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    drv = neo4j_driver()
    q_dev = """
    MATCH (a:Account {account_id:$id})-[:USES_DEVICE]->(d:Device)
    RETURN d.device_id AS device_id, size( (d)<-[:USES_DEVICE]-(:Account) ) AS accounts
    ORDER BY accounts DESC LIMIT $k
    """
    q_ip = """
    MATCH (a:Account {account_id:$id})-[:SEEN_AT_IP]->(ip:Ip)
    RETURN ip.addr AS ip, size( (ip)<-[:SEEN_AT_IP]-(:Account) ) AS accounts
    ORDER BY accounts DESC LIMIT $k
    """
    with drv.session() as s:
        dev_rows = [r.data() for r in s.run(q_dev, id=account_id, k=top_k)]
        ip_rows  = [r.data() for r in s.run(q_ip,  id=account_id, k=top_k)]
    return dev_rows, ip_rows

# ------------------ GRAPH RENDER ------------------
def build_pyvis_from_bundle(bundle: Dict[str, Any], include_peers: bool) -> Network:
    net = Network(height="650px", width="100%", directed=True, notebook=False)
    net.toggle_physics(True)

    def add(node_id, label, title, shape="dot", color=None, size=None):
        net.add_node(node_id, label=label, title=title, shape=shape, color=color, size=size)

    acc = bundle["account"]
    acct_id = acc.get("account_id") or acc.get("id")
    add(f"acct:{acct_id}", acct_id, "Account", shape="dot", color="#4c6ef5", size=25)

    # Transactions
    for t in bundle["txns"]:
        tid = t.get("id")
        label = "Transaction"
        tt = "<br>".join([f"{k}: {v}" for k, v in dict(t).items()])
        add(f"txn:{tid}", label, tt, shape="box", color="#228be6")
        net.add_edge(f"acct:{acct_id}", f"txn:{tid}", label="MADE")

    # Devices
    for d in bundle["devices"]:
        did = d.get("device_id")
        add(f"dev:{did}", did, "Device", shape="triangle", color="#2b8a3e")
        net.add_edge(f"acct:{acct_id}", f"dev:{did}", label="USES_DEVICE")

    # IPs
    for ip in bundle["ips"]:
        addr = ip.get("addr")
        add(f"ip:{addr}", addr, "IP", shape="hexagon", color="#e8590c")
        net.add_edge(f"acct:{acct_id}", f"ip:{addr}", label="SEEN_AT_IP")

    if include_peers:
        # Peers sharing devices
        for p in bundle["device_peers"]:
            pid = p.get("account_id") or p.get("id")
            add(f"acct:{pid}", pid, "Peer (shared device)", shape="dot", color="#82c91e")
            for d in bundle["devices"]:
                net.add_edge(f"acct:{pid}", f"dev:{d.get('device_id')}", label="USES_DEVICE")

        # Peers sharing IPs
        for p in bundle["ip_peers"]:
            pid = p.get("account_id") or p.get("id")
            add(f"acct:{pid}", pid, "Peer (shared IP)", shape="dot", color="#fab005")
            for ip in bundle["ips"]:
                net.add_edge(f"acct:{pid}", f"ip:{ip.get('addr')}", label="SEEN_AT_IP")

    return net

def render_pyvis(net: Network):
    with tempfile.TemporaryDirectory() as td:
        html_path = Path(td) / "graph.html"
        try:
            net.save_graph(str(html_path))   # pyvis >= 0.3.2
        except Exception:
            net.write_html(str(html_path))   # older pyvis fallback
        html = html_path.read_text(encoding="utf-8")
    st.components.v1.html(html, height=680, scrolling=True)

# ------------------ UI ------------------
st.set_page_config(page_title="Fraud Graph Lookup", layout="wide")
st.title("🔎 Account Graph & Risk View")

with st.sidebar:
    st.header("Search")
    account_id = st.text_input("Enter Account ID", value="")
    tx_limit = st.slider("Max transactions to show", min_value=5, max_value=200, value=50, step=5)
    include_peers = st.checkbox("Include peer accounts (shared device/IP)", value=True)
    # kept for compatibility (not used by the new graph builder)
    limit = st.slider("Max relationships returned (unused in new graph)", min_value=100, max_value=2000, value=500, step=100)
    run = st.button("Lookup")

tab1, tab2, tab3 = st.tabs(["Graph", "Features", "Details"])

if run and account_id.strip():
    acct = account_id.strip()
    reg = check_registration(acct)
    if CHECK_PG and not reg["registered"]:
        st.warning(f"Account {acct} not found in Postgres; showing Neo4j/Redis anyway.")

    # ---------------- Graph Tab ----------------
    with tab1:
        st.subheader("Graph")
        try:
            bundle = fetch_account_bundle(acct, tx_limit=tx_limit)
            if not bundle:
                st.warning("No graph found for this account. Ensure the account exists and has events.")
            else:
                net = build_pyvis_from_bundle(bundle, include_peers=include_peers)
                render_pyvis(net)
        except Exception as e:
            st.error(f"Graph render failed: {e}")

    # ---------------- Features Tab ----------------
    with tab2:
        st.subheader("Online Features")
        data_sources = []

        feats = get_online_features_redis(acct)
        if feats:
            st.dataframe(pd.DataFrame([feats]))
            data_sources.append("redis")

        if USE_FEAST:
            try:
                ffeats = get_online_features_feast(acct)
                if ffeats:
                    rows = []
                    for i in range(len(list(ffeats.values())[0])):
                        row = {k: v[i] for k, v in ffeats.items()}
                        rows.append(row)
                    st.caption("Feast features")
                    st.dataframe(pd.DataFrame(rows))
                    data_sources.append("feast")
            except Exception:
                st.caption("Feast read failed.")

        if not data_sources:
            st.info("No online features found in Redis/Feast.")

        st.subheader("Derived Signals")
        try:
            txn_count = feats.get("txn_count_1h")
            txn_sum = feats.get("txn_sum_1h")
            dev_div = feats.get("device_diversity_7d")
            zscore_val = feats.get("zscore_amount")
            derived = {
                "txn_count_1h": txn_count,
                "txn_sum_1h": txn_sum,
                "device_diversity_7d": dev_div,
                "zscore_amount": zscore_val,
                "avg_amount_1h": (txn_sum / txn_count) if txn_count else None
            }
            st.json(derived)
        except Exception:
            st.caption("Unable to compute derived signals from features.")

        st.subheader("Peer / Fan-out Summary")
        try:
            dev_rows, ip_rows = fetch_fanout_summaries(acct, top_k=10)
            col1, col2 = st.columns(2)
            with col1:
                st.caption("Devices used by this account (accounts sharing each)")
                st.dataframe(pd.DataFrame(dev_rows))
            with col2:
                st.caption("IPs seen for this account (accounts sharing each)")
                st.dataframe(pd.DataFrame(ip_rows))

            # Simple exception heuristics (tune thresholds)
            DEV_THRESHOLD = 5
            IP_THRESHOLD  = 8
            exceptions = []
            for r in dev_rows:
                if r["accounts"] >= DEV_THRESHOLD:
                    exceptions.append({
                        "type": "shared_device",
                        "id": r["device_id"],
                        "accounts": r["accounts"],
                        "action": "Review linked accounts / device velocity; consider step-up auth"
                    })
            for r in ip_rows:
                if r["accounts"] >= IP_THRESHOLD:
                    exceptions.append({
                        "type": "shared_ip",
                        "id": r["ip"],
                        "accounts": r["accounts"],
                        "action": "Check VPN/proxy; verify geo; consider temporary blocklist"
                    })
            if exceptions:
                st.subheader("Exceptions")
                st.dataframe(pd.DataFrame(exceptions))
            else:
                st.caption("No fan-out exceptions at current thresholds.")
        except Exception:
            st.caption("Peer summary unavailable.")

    # ---------------- Details Tab ----------------
    with tab3:
        st.subheader("Registration / Metadata")
        st.json(reg)

else:
    st.info("Enter an Account ID and click **Lookup**.")
