# ui/live_ops.py
import os
import requests
import pandas as pd
import streamlit as st

API = os.getenv("API_BASE", "http://localhost:9000")

st.set_page_config(page_title="Fraud Live Ops", layout="wide")
st.title("Fraud Live Ops")

# -----------------------------
# Helpers
# -----------------------------
def safe_json(url: str, params: dict | None = None, timeout: int = 10):
    """GET JSON and always return a list-ish structure."""
    try:
        r = requests.get(url, params=params or {}, timeout=timeout)
        r.raise_for_status()
        data = r.json()
        if data is None:
            return []
        if isinstance(data, list):
            return data
        if isinstance(data, dict):
            return [data]
        return []
    except Exception as e:
        st.warning(f"Failed to load {url}: {e}")
        return []

def to_df(data) -> pd.DataFrame:
    if isinstance(data, pd.DataFrame):
        return data.copy()
    if data is None:
        return pd.DataFrame()
    if isinstance(data, list):
        return pd.DataFrame(data)
    if isinstance(data, dict):
        return pd.DataFrame([data])
    return pd.DataFrame()

def fmt_num(x, nd=2):
    try:
        return f"{float(x):,.{nd}f}"
    except Exception:
        return x

def _row_bg(decision: str, risk: float) -> str:
    """Color palette for the compact colored table."""
    try:
        risk = max(0.0, min(float(risk or 0.0), 1.0))  # clamp 0..1
    except Exception:
        risk = 0.0
    if decision == "HARD_BLOCK":
        return f"background-color: rgba(255, 59, 48, {0.15 + 0.55*risk})"
    if decision == "SOFT_BLOCK":
        return f"background-color: rgba(255, 149, 0, {0.12 + 0.50*risk})"
    if decision == "ALERT":
        return f"background-color: rgba(255, 214, 10, {0.08 + 0.40*risk})"
    return "background-color: rgba(0,0,0,0)"

def color_rows(df: pd.DataFrame):
    """Return a Styler that shades rows by decision & risk."""
    if df.empty:
        return df.style

    def _style_row(row: pd.Series):
        style = _row_bg(row.get("decision", ""), row.get("risk_score", 0.0))
        # left border accent for very high risk
        try:
            if float(row.get("risk_score", 0) or 0) >= 0.90:
                style = style + "; border-left: 6px solid #ff3b30"
        except Exception:
            pass
        return [style] * len(row)

    styler = (df.style
              .apply(_style_row, axis=1)
              .set_properties(subset=pd.IndexSlice[:, ["risk_score"]],
                              **{"font-weight": "600"}))

    # Only format columns that remain numeric in this view
    fmt_map = {}
    if "risk_score" in df.columns and pd.api.types.is_numeric_dtype(df["risk_score"]):
        fmt_map["risk_score"] = "{:.2f}"
    if "geo_velocity_kmph" in df.columns and pd.api.types.is_numeric_dtype(df["geo_velocity_kmph"]):
        fmt_map["geo_velocity_kmph"] = "{:,.0f}"
    if "device_change_ratio_7d" in df.columns and pd.api.types.is_numeric_dtype(df["device_change_ratio_7d"]):
        fmt_map["device_change_ratio_7d"] = "{:.3f}"

    if fmt_map:
        styler = styler.format(fmt_map)

    return styler

# -----------------------------
# Sidebar controls
# -----------------------------
with st.sidebar:
    st.header("View")
    limit = st.slider("Rows", min_value=50, max_value=2000, value=300, step=50)
    show_params = st.toggle("Show parameters", value=True)
    st.caption("Tip: hit your browser refresh if you want a fresh pull.")

# -----------------------------
# KPIs
# -----------------------------
kpi = {}
try:
    kpi = requests.get(f"{API}/kpi", timeout=10).json() or {}
except Exception as e:
    st.error(f"Error loading KPI: {e}")
    kpi = {"alerts_5m": 0, "blocked": 0, "fp_rate": 0.0}

k1, k2, k3 = st.columns(3)
k1.metric("Alerts (5m)", kpi.get("alerts_5m", 0))
k2.metric("Blocked", kpi.get("blocked", 0))
k3.metric("FP Rate (24h)", f"{float(kpi.get('fp_rate', 0.0)):.1%}")

# -----------------------------
# Recent Alerts (main grid)
# -----------------------------
st.subheader("Recent Alerts")

alerts = safe_json(f"{API}/alerts", params={"limit": limit})
df = to_df(alerts)

if not df.empty:
    # Normalize / format
    if "ts" in df.columns:
        df["ts"] = pd.to_datetime(df["ts"], errors="coerce")
        df = df.sort_values("ts", ascending=False)

    # Human-friendly strings for the main grid
    if "amount" in df.columns:
        df["amount"] = df["amount"].apply(lambda v: fmt_num(v, 2))

    if "risk_score" in df.columns:
        df["risk_score"] = pd.to_numeric(df["risk_score"], errors="coerce").round(3)

    if "reason_codes" in df.columns:
        df["reason_codes"] = df["reason_codes"].apply(
            lambda x: ", ".join(x) if isinstance(x, (list, tuple)) else x
        )

base_cols = ["ts", "account_id", "amount", "decision", "risk_score"]
param_cols = [
    "geo_velocity_kmph",
    "geo_velocity_flag",
    "device_change_ratio_7d",
    "device_change_flag",
    "reason_codes",
]
cols = [c for c in base_cols if c in df.columns]
if show_params:
    cols += [c for c in param_cols if c in df.columns]
if not cols:
    cols = list(df.columns)

st.dataframe(df[cols], use_container_width=True, height=480)

# -----------------------------
# Top Alerts (colored rows)
# -----------------------------
st.markdown("### Top Alerts (colored rows)")
left, right = st.columns([1, 3])
with left:
    top_n = st.slider("Show top N", 20, 500, 100, 10, key="top_colored")
    min_risk = st.slider("Min. risk", 0.0, 1.0, 0.0, 0.01)

# Filter + sort
df_top = df.copy()
if not df_top.empty:
    if "risk_score" in df_top.columns:
        df_top["risk_score"] = pd.to_numeric(df_top["risk_score"], errors="coerce")
        df_top = df_top[df_top["risk_score"].fillna(0) >= float(min_risk)]
    if "ts" in df_top.columns:
        df_top = df_top.sort_values(["risk_score", "ts"], ascending=[False, False])
    else:
        df_top = df_top.sort_values(["risk_score"], ascending=[False])
    df_top = df_top.head(top_n)

with right:
    if df_top.empty:
        st.info("No rows to display for the current filters.")
    else:
        st.dataframe(color_rows(df_top[cols]), use_container_width=True, height=420)
        st.caption("Row color = decision (red/orange/yellow), intensity = risk score.")
