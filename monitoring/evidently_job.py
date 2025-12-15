#monitoring/evidently_job.py
# Placeholder for Evidently report generation.
# In production: compare live production window vs. reference training window.
from evidently.report import Report
from evidently.metrics import DataDriftPreset
import pandas as pd

def run_report(reference_csv: str, current_csv: str, out_html: str):
    ref = pd.read_csv(reference_csv)
    cur = pd.read_csv(current_csv)
    r = Report(metrics=[DataDriftPreset()])
    r.run(reference_data=ref, current_data=cur)
    r.save_html(out_html)
