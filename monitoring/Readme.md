pip install -r monitoring/requirements.txt
python monitoring/jobs/offline_drift_report.py
python monitoring/jobs/online_parity_check.py
uvicorn monitoring.exporters.prometheus_exporter:app --host 0.0.0.0 --port 9300
