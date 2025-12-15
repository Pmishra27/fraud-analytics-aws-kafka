FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

# xgboost needs libgomp at runtime
RUN apt-get update && apt-get install -y --no-install-recommends \
    libgomp1 ca-certificates && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN python -m pip install --upgrade pip && \
    python -m pip install -r /app/requirements.txt

# your app code
COPY . /app/

# run on 9004 by default
ENV PORT=9004
EXPOSE 9004
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "9004"]
