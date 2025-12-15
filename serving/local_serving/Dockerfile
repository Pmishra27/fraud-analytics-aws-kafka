# -----------------------------------------------------------------------------
# serving/local_serving/Dockerfile
# Multi-mode local serving image:
#   - SERVE_MODE=app     → local_serving.app (monolith: ML + rules + graph + kafka)
#   - SERVE_MODE=hybrid  → local_serving.model_rule_api (ML + YAML rules, lighter)
#   - SERVE_MODE=train   → local_serving.model_test_api (ML-only model tester)
# -----------------------------------------------------------------------------

FROM python:3.11-slim

# --- Runtime basics & build tools (for numpy/pandas and friends) -------------
RUN apt-get update && apt-get install -y --no-install-recommends \
      build-essential curl ca-certificates && \
    rm -rf /var/lib/apt/lists/*

# --- Python env hygiene ------------------------------------------------------
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# --- Install Python dependencies --------------------------------------------
# Keep requirements install cached separately for faster rebuilds
COPY serving/local_serving/requirements.txt /tmp/requirements.txt
RUN python -m pip install --upgrade pip && \
    pip install --no-cache-dir -r /tmp/requirements.txt

# --- Copy only what we need --------------------------------------------------
COPY serving/local_serving /app/local_serving
# shared modules these local apps import
COPY features /app/features
COPY graph /app/graph
COPY rules /app/rules

# --- Default environment (can be overridden at run time) ---------------------
ENV MLFLOW_TRACKING_URI=http://mlflow:5000 \
    MODEL_URI=models:/fraud_xgb_model@champion \
    LOG_LEVEL=INFO \
    SERVE_MODE=hybrid \
    ENABLE_RICH_RULES=true \
    KAFKA_BOOTSTRAP=127.0.0.1:9092 \
    DECISIONS_TOPIC=decisions.local \
    REDIS_HOST=127.0.0.1 \
    REDIS_PORT=6379

EXPOSE 8080

# --- Optional healthcheck: requires curl (installed above) -------------------
HEALTHCHECK --interval=10s --timeout=5s --retries=10 CMD \
  sh -c 'curl -fsS http://127.0.0.1:8080/health >/dev/null || exit 1'

# --- Entry command: select app by SERVE_MODE --------------------------------
# Options:
#   SERVE_MODE=train   → local_serving.model_test_api:app
#   SERVE_MODE=hybrid  → local_serving.model_rule_api:app
#   SERVE_MODE=app     → local_serving.app:app
CMD ["/bin/sh", "-c", "\
  case \"$SERVE_MODE\" in \
    train)  exec uvicorn local_serving.model_test_api:app  --host 0.0.0.0 --port 8080 ;; \
    hybrid) exec uvicorn local_serving.model_rule_api:app  --host 0.0.0.0 --port 8080 ;; \
    app)    exec uvicorn local_serving.app:app             --host 0.0.0.0 --port 8080 ;; \
    *)      echo \"Unknown SERVE_MODE='$SERVE_MODE' (use train|hybrid|app)\" >&2; exit 2 ;; \
  esac"]
