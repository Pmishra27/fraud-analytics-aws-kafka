# ui/streamlit_app.py
import os
import json
import datetime as dt
from typing import Dict, Any, Optional, List

import pandas as pd
import streamlit as st

# --- Optional deps ---
FS = None
R = None
try:
    from feast import FeatureStore
except Exception:
    FeatureStore = None

try:
    import redis
except Exception:
    redis = None

# --- Neo4j driver ---
from neo4j import GraphDatabase

# ==============================
# CONFIG (env-driven)
# ==============================
NEO4J_URI = os.getenv("NEO4J_URI", "bolt://neo4j:7687")
NEO4J_USER = os.getenv("NEO4J_USER", "neo4j")
NEO4J_PASSWORD = os.getenv("NEO4J_PASSWORD", "")
NEO4J_DATABASE = os.getenv("NEO4J_DATABASE", "neo4j")

FEAST_REPO = os.getenv("FEAST_REPO", "features")
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))

# ==============================
# STREAMLIT LAYOUT
# ==============================
st.set_page_config(page_title="Fraud Analytics Dashboard", layout="wide")
st.title("🔎 Fraud Analytics Dashboard")

with st.sidebar:
    st.header("Connections")
    st.caption("All connections are optional; the app will degrade gracefully.")
    st.text_input("Neo4j URI", value=NEO4J_URI, key="neo4j_uri")
    st.text_input("Neo4j User", value=NEO4J_USER, key="neo4j_user")
    st.text_input("Neo4j Password", value=NEO4J_PASSWORD, type="password", key="neo4j_pw")
    st.text_input("Neo4j Database", value=NEO4J_DATABASE, key="neo4j_db")

    st.divider()
    st.subheader("Feast (optional)")
    st.text_input("Feast repo path", value=FEAST_REPO, key="feast_repo")

    st.divider()
    st.subheader("Redis (optional)")
    st.text_input("Redis host", value=REDIS_HOST, key="redis_host")
    st.number_input("Redis port", value=REDIS_PORT, key="redis_port")

# ==============================
# CONNECTION HELPERS
# ==============================
@st.cache_resource(show_spinner=False)
def get_neo4j_driver(uri: str, user: str, pw: str):
    try:
        drv = GraphDatabase.driver(uri, auth=(user, pw))
        with drv.session() as s:
            s.run("RETURN 1")
        return drv
    except Exception as e:
        st.warning(f"Neo4j not available: {e}")
        return None

@st.cache_resource(show_spinner=False)
def get_feast(repo_path: str):
    if FeatureStore is None:
        return None
    try:
        return FeatureStore(repo_path=repo_path)
    except Exception as e:
        st.warning(f"Feast disabled: {e}")
        return None

@st.cache_resource(show_spinner=False)
def get_redis(host: str, port: int):
    if redis is None:
        return None
    try:
        r = redis.Redis(host=host, port=int(port), db=0)
        r.ping()
        return r
    except Exception as e:
        st.warning(f"Redis disabled: {e}")
        return None

driver = get_neo4j_driver(st.session_state.neo4j_uri, st.session_state.neo4j_user, st.session_state.neo4j_pw)
FS = get_feast(st.session_state.feast_repo)
R = get_redis(st.session_state.redis_host, st.session_state.redis_port)

# ==============================
# DATA HELPERS (Neo4j queries)
# ==============================
@st.cache_data(ttl=10, show_spinner=False)
def q_reused_devices(database: str) -> pd.DataFrame:
    if not driver:
        return pd.DataFrame()
    cypher = """
    MATCH (a1:Account)-[:USES_DEVICE]->(d:Device)<-[:USES_DEVICE]-(a2:Account)
    WHERE a1.id <> a2.id
    WITH d, collect(DISTINCT a1.id) + collect(DISTINCT a2.id) AS accts
    RETURN d.id AS device_id, accts, size(apoc.coll.toSet(accts)) AS account_count
    ORDER BY account_count DESC
    LIMIT 50
    """
    with driver.session(database=database) as s:
        recs = s.run(cypher).data()
    df = pd.DataFrame(recs)
    if not df.empty:
        df["accounts"] = df["accts"].apply(lambda xs: list(sorted(set(xs))) if isinstance(xs, list) else [])
        df = df.drop(columns=["accts"])
    return df

@st.cache_data(ttl=10, show_spinner=False)
def q_reused_ips(database: str) -> pd.DataFrame:
    if not driver:
        return pd.DataFrame()
    cypher = """
    MATCH (a1:Account)-[:SEEN_AT_IP]->(ip:Ip)<-[:SEEN_AT_IP]-(a2:Account)
    WHERE a1.id <> a2.id
    WITH ip, collect(DISTINCT a1.id) + collect(DISTINCT a2.id) AS accts
    RETURN ip.addr AS ip, accts, size(apoc.coll.toSet(accts)) AS account_count
    ORDER BY account_count DESC
    LIMIT 50
    """
    with driver.session(database=database) as s:
        recs = s.run(cypher).data()
    df = pd.DataFrame(recs)
    if not df.empty:
        df["accounts"] = df["accts"].apply(lambda xs: list(sorted(set(xs))) if isinstance(xs, list) else [])
        df = df.drop(columns=["accts"])
    return df

@st.cache_data(ttl=10, show_spinner=False)
def q_top_risky_txns(database: str, min_score: float, min_amount: float, limit: int) -> pd.DataFrame:
    if not driver:
        return pd.DataFrame()
    cypher = """
    MATCH (t:Transaction)<-[:MADE]-(a:Account)
    WHERE coalesce(t.score,0.0) >= $min_score AND coalesce(t.amount,0.0) >= $min_amount
    RETURN t.id AS txn_id, a.id AS account_id, t.amount AS amount, t.score AS score,
           t.decision AS decision, t.ts AS ts
    ORDER BY score DESC, amount DESC
    LIMIT $limit
    """
    with driver.session(database=database) as s:
        recs = s.run(cypher, min_score=min_score, min_amount=min_amount, limit=limit).data()
    df = pd.DataFrame(recs)
    if not df.empty and "ts" in df.columns:
        df["ts"] = df["ts"].astype(str)
    return df

@st.cache_data(ttl=10, show_spinner=False)
def q_account_summary(database: str, account_id: str) -> Dict[str, Any]:
    if not driver:
        return {}
    cypher = """
    MATCH (a:Account {id:$aid})
    OPTIONAL MATCH (a)-[:MADE]->(t:Transaction)
    WITH a, count(t) AS txn_count, coalesce(sum(t.amount),0.0) AS total_amount
    RETURN a.id AS account_id, txn_count, total_amount,
           a.txn_count_1h AS txn_count_1h, a.txn_sum_1h AS txn_sum_1h,
           a.zscore_amount AS zscore_amount, a.acct_age_days AS acct_age_days,
           a.device_diversity_7d AS device_diversity_7d
    """
    with driver.session(database=database) as s:
        rec = s.run(cypher, aid=account_id).single()
    return rec.data() if rec else {}

# ==============================
# OPTIONAL FEATURE LOOKUPS
# ==============================
def fetch_feast_features(aid: str) -> Dict[str, Any]:
    if not FS:
        return {}
    try:
        out = FS.get_online_features(
            features=[
                "txn_stats_1h:txn_count_1h",
                "txn_stats_1h:txn_sum_1h",
                "txn_stats_1h:zscore_amount",
                "txn_stats_1h:acct_age_days",
                "txn_stats_1h:device_diversity_7d",
            ],
            entity_rows=[{"account_id": aid}],
        ).to_dict()
        return {k: (v[0] if isinstance(v, list) else v) for k, v in out.items()}
    except Exception as e:
        st.warning(f"Feast fetch failed: {e}")
        return {}

def fetch_redis_serving(aid: str) -> Dict[str, Any]:
    if not R:
        return {}
    try:
        raw = R.get(f"account_txn_stats:{aid}")
        return json.loads(raw) if raw else {}
    except Exception as e:
        st.warning(f"Redis fetch failed: {e}")
        return {}

# ==============================
# TABS
# ==============================
tab1, tab2, tab3, tab4 = st.tabs(["Overview", "Reused Devices", "Reused IPs", "Account Lookup"])

with tab1:
    st.subheader("Top Risky Transactions")
    c1, c2, c3 = st.columns(3)
    min_score = c1.slider("Minimum model score", 0.0, 1.0, 0.75, 0.01)
    min_amount = c2.number_input("Minimum amount", value=100.0, step=10.0)
    limit = int(c3.number_input("Max rows", min_value=10, max_value=1000, value=100, step=10))

    df_risky = q_top_risky_txns(st.session_state.neo4j_db, min_score, min_amount, limit)
    st.dataframe(df_risky, use_container_width=True)

with tab2:
    st.subheader("Devices used by multiple accounts")
    if driver:
        df_dev = q_reused_devices(st.session_state.neo4j_db)
        top = int(st.number_input("Show top N", min_value=5, max_value=200, value=50, step=5))
        st.dataframe(df_dev.head(top), use_container_width=True)
        st.caption("Pattern: (Account)-[:USES_DEVICE]->(Device)<-[:USES_DEVICE]-(Account)")

with tab3:
    st.subheader("IPs seen across multiple accounts")
    if driver:
        df_ip = q_reused_ips(st.session_state.neo4j_db)
        top = int(st.number_input("Show top N ", min_value=5, max_value=200, value=50, step=5, key="ipn"))
        st.dataframe(df_ip.head(top), use_container_width=True)
        st.caption("Pattern: (Account)-[:SEEN_AT_IP]->(Ip)<-[:SEEN_AT_IP]-(Account)")

with tab4:
    st.subheader("Account Lookup")
    aid = st.text_input("Account ID", value="")
    go = st.button("Lookup")
    if go and aid.strip():
        neo = q_account_summary(st.session_state.neo4j_db, aid.strip())
        feast = fetch_feast_features(aid.strip())
        rjs = fetch_redis_serving(aid.strip())

        c1, c2, c3 = st.columns(3)
        with c1:
            st.metric("Transactions (total)", neo.get("txn_count", 0))
            st.metric("Total amount", f"{neo.get('total_amount', 0.0):,.2f}")
        with c2:
            st.metric("txn_count_1h", neo.get("txn_count_1h") or feast.get("txn_count_1h") or rjs.get("txn_count_1h", 0))
            st.metric("txn_sum_1h", neo.get("txn_sum_1h") or feast.get("txn_sum_1h") or rjs.get("txn_sum_1h", 0.0))
        with c3:
            st.metric("zscore_amount", neo.get("zscore_amount") or feast.get("zscore_amount") or rjs.get("zscore_amount", 0.0))
            st.metric("device_diversity_7d", neo.get("device_diversity_7d") or feast.get("device_diversity_7d") or rjs.get("device_diversity_7d", 0))

        st.write("**Feast features**", feast or "(none)")
        st.write("**Redis JSON features**", rjs or "(none)")
        st.write("**Neo4j account node snapshot**", neo or "(none)")

st.sidebar.divider()
st.sidebar.caption("Tip: Use `.env` to set NEO4J_* / FEAST_REPO / REDIS_*")
