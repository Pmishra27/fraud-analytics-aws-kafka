#serving/Dockerfile
FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt
COPY serving/ /app/serving/
ENV MODEL_URI=models:/fraud_xgb_prod/Production
CMD ["uvicorn","serving.app:app","--host","0.0.0.0","--port","8080"]
