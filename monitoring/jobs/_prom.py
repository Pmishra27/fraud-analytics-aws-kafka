# monitoring/jobs/_prom.py
import os, tempfile

def write_prom_metrics(metrics_path: str, metrics: dict):
    d = os.path.dirname(metrics_path)
    os.makedirs(d, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".__prom.", dir=d)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            for k, v in metrics.items():
                if isinstance(v, bool):
                    v = 1 if v else 0
                f.write(f"{k} {v}\n")
        os.replace(tmp, metrics_path)  # atomic
    except Exception:
        try: os.unlink(tmp)
        except Exception: pass
        raise
