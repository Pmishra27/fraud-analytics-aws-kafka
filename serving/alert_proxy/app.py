# serving/alert_proxy/app.py
"""
Alert Proxy API (FastAPI)

Endpoints
---------
GET /healthz      : health status (checks Postgres); sets Prometheus health gauge.
GET /alerts       : most recent alerts (from edd_exception_event), limit=1..2000.
GET /kpi          : simple KPI counts (5m + totals).
GET /metrics      : Prometheus metrics.

Notes
-----
- Uses psycopg2 ThreadedConnectionPool for efficient DB access.
- Exposes Prometheus metrics:
    * alertproxy_request_total{method,endpoint,http_status}
    * alertproxy_request_latency_seconds{endpoint}
    * alertproxy_db_queries_total{name,status}
    * alertproxy_db_latency_seconds{name}
    * alertproxy_health_status (gauge: 1 ok / 0 degraded)
- Keep Prometheus scraping at metrics_path=/metrics.

Env
---
PG_DSN (default: postgresql://fraud:fraudpass@postgres:5432/frauddb)
ENABLE_CORS ("1" to allow all origins; default "1")
API_DEFAULT_LIMIT (default 200)
API_MAX_LIMIT     (default 2000)
"""

from __future__ import annotations

import os
import time
from datetime import timedelta  # (kept for compatibility if you extend)
from typing import Any, Dict, List, Optional

import psycopg2
from psycopg2.pool import ThreadedConnectionPool
from psycopg2.extras import RealDictCursor

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, PlainTextResponse

from prometheus_client import (
    Counter,
    Histogram,
    Gauge,
    generate_latest,
    CONTENT_TYPE_LATEST,
)

# =========================
# Config / Environment
# =========================
PG_DSN = os.getenv("PG_DSN", "postgresql://fraud:fraudpass@postgres:5432/frauddb")
ENABLE_CORS = os.getenv("ENABLE_CORS", "1") == "1"

API_DEFAULT_LIMIT = int(os.getenv("API_DEFAULT_LIMIT", "200"))
API_MAX_LIMIT = int(os.getenv("API_MAX_LIMIT", "2000"))

# =========================
# Prometheus metrics
# =========================
REQUEST_COUNT = Counter(
    "alertproxy_request_total",
    "Total HTTP requests",
    ["method", "endpoint", "http_status"],
)
REQUEST_LATENCY = Histogram(
    "alertproxy_request_latency_seconds",
    "HTTP request latency (seconds)",
    ["endpoint"],
)
DB_QUERIES = Counter(
    "alertproxy_db_queries_total",
    "DB queries executed",
    ["name", "status"],  # ok|err
)
DB_LATENCY = Histogram(
    "alertproxy_db_latency_seconds",
    "DB query latency (seconds)",
    ["name"],
)
HEALTH_GAUGE = Gauge(
    "alertproxy_health_status",
    "1 if healthy else 0",
)

# =========================
# FastAPI app & middleware
# =========================
app = FastAPI(title="Alert Proxy", version="2.0.0")

if ENABLE_CORS:
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
        allow_credentials=True,
    )

@app.middleware("http")
async def _metrics_middleware(request: Request, call_next):
    start = time.perf_counter()
    status = 500
    try:
        response = await call_next(request)
        status = getattr(response, "status_code", 200)
        return response
    finally:
        dur = time.perf_counter() - start
        REQUEST_COUNT.labels(request.method, request.url.path, str(status)).inc()
        REQUEST_LATENCY.labels(request.url.path).observe(dur)

# =========================
# Postgres connection pool
# =========================
pg_pool: Optional[ThreadedConnectionPool] = None

@app.on_event("startup")
def _startup():
    global pg_pool
    pg_pool = ThreadedConnectionPool(minconn=1, maxconn=10, dsn=PG_DSN)

@app.on_event("shutdown")
def _shutdown():
    try:
        if pg_pool:
            pg_pool.closeall()
    except Exception:
        pass

def _db_query(name: str, sql: str, args: tuple = ()) -> List[Dict[str, Any]]:
    """Run a single read-only query and return list of dict rows."""
    if not pg_pool:
        raise HTTPException(500, "DB pool not initialized")
    t0 = time.perf_counter()
    conn = None
    try:
        conn = pg_pool.getconn()
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql, args)
            rows = cur.fetchall()
        DB_QUERIES.labels(name, "ok").inc()
        return [dict(r) for r in rows]
    except Exception as e:
        DB_QUERIES.labels(name, "err").inc()
        raise HTTPException(500, f"DB error in '{name}': {e}")
    finally:
        DB_LATENCY.labels(name).observe(time.perf_counter() - t0)
        if conn is not None:
            pg_pool.putconn(conn)

# =========================
# Routes
# =========================
@app.get("/metrics")
def metrics():
    """Prometheus metrics endpoint."""
    return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)

@app.get("/healthz")
def healthz():
    ok = False
    try:
        _ = _db_query("healthz", "SELECT 1", ())
        ok = True
    except HTTPException:
        ok = False
    HEALTH_GAUGE.set(1 if ok else 0)
    return JSONResponse(
        status_code=200 if ok else 503,
        content={"status": "ok" if ok else "degraded"},
    )

@app.get("/alerts")
def alerts(limit: int = Query(API_DEFAULT_LIMIT, ge=1, le=API_MAX_LIMIT)):
    """
    Return most recent alerts with parameters/flags so UI can display them.
    Data source: edd_exception_event
    """
    sql = """
        SELECT
          event_ts                                  AS ts,
          account_id,
          amount::float8                            AS amount,
          COALESCE(decision,'PASS')                 AS decision,
          COALESCE(risk_score,0.0)::float8          AS risk_score,
          -- parameters / signals
          geo_velocity_kmph::float8,
          geo_velocity_flag,
          device_change_ratio_7d::float8,
          device_change_flag,
          reason_codes
        FROM edd_exception_event
        WHERE decision IS NOT NULL      -- only rows that became alerts/blocks
        ORDER BY event_ts DESC
        LIMIT %s
    """
    rows = _db_query("list_alerts", sql, (limit,))
    return rows

@app.get("/kpi")
def kpi():
    """
    Returns:
      - alerts_5m    : count of records with decision in last 5 minutes
      - blocked      : total count of SOFT_BLOCK/HARD_BLOCK
      - fp_rate      : placeholder (0.0)
    """
    sql_5m = """
        SELECT
          COUNT(*) FILTER (WHERE decision IS NOT NULL)                        AS alerts_5m,
          COUNT(*) FILTER (WHERE decision IN ('SOFT_BLOCK','HARD_BLOCK'))     AS blocked_5m
        FROM edd_exception_event
        WHERE event_ts >= NOW() - INTERVAL '5 minutes'
    """
    sql_totals = """
        SELECT
          COUNT(*) FILTER (WHERE decision IN ('SOFT_BLOCK','HARD_BLOCK')) AS blocked_total
        FROM edd_exception_event
    """
    r5 = _db_query("kpi_5m", sql_5m, ())
    rt = _db_query("kpi_totals", sql_totals, ())
    a5 = r5[0] if r5 else {"alerts_5m": 0, "blocked_5m": 0}
    bt = int(rt[0]["blocked_total"]) if rt else 0
    return {
        "alerts_5m": int(a5.get("alerts_5m", 0)),
        "blocked": bt,
        "fp_rate": 0.0,  # placeholder
    }
