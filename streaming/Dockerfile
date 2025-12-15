# streaming/Dockerfile
# Fast Python base from GHCR (avoids Docker Hub pull issues)
FROM ghcr.io/astral-sh/uv:python3.11-bookworm

WORKDIR /app

ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update -qq && \
    apt-get install -y --no-install-recommends ca-certificates && \
    rm -rf /var/lib/apt/lists/*

# Copy dependency spec first for better caching
COPY streaming/requirements.txt ./requirements.txt

# Install deps using uv (very fast). Add boto3 explicitly if not in requirements.txt.
RUN uv pip install --system --no-cache -r requirements.txt && \
    uv pip install --system --no-cache boto3

# Copy app code
COPY streaming/feature_updator.py ./feature_updator.py
# Optional: include simulator so you can generate test data from inside this container too
COPY simulation ./simulation

# Defaults (override in compose env:)
ENV PYTHONUNBUFFERED=1 \
    LOG_LEVEL=INFO \
    # feature_updator.py config
    KAFKA_BOOTSTRAP=kafka:9092 \
    PAYMENTS_TOPIC=txn.payments.v1 \
    CONSUMER_GROUP=feature-updater.v2 \
    REDIS_HOST=redis \
    REDIS_PORT=6379 \
    REDIS_DB_FEATURES=0 \
    RULES_REDIS_DB=1 \
    SERVING_TTL_SECONDS=3600 \
    METRICS_PORT=8011 \
    # legacy names kept for compatibility
    KAFKA_TOPIC=txn.payments.v1 \
    KAFKA_GROUP_ID=feature-updator \
    KAFKA_CLIENT_ID=feature-updator \
    REDIS_DB=0 \
    KEY_PREFIX=account_txn_stats:

EXPOSE 8011
CMD ["python", "-u", "feature_updator.py"]
