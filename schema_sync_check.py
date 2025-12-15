#!/usr/bin/env python3
from __future__ import annotations

import argparse
import glob
import json
import os
import typing as t
from dataclasses import dataclass, field

def _try_import(name: str):
    try:
        return __import__(name)
    except Exception:
        return None

pd = _try_import("pandas")
pa = _try_import("pyarrow")
pq = _try_import("pyarrow.parquet")
redis = _try_import("redis")
feast = _try_import("feast")
mlflow = _try_import("mlflow")

@dataclass
class SectionResult:
    name: str
    ok: bool
    details: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)

    def log_ok(self, msg: str):
        self.details.append(f"✅ {msg}")

    def log_warn(self, msg: str):
        self.warnings.append(f"⚠️  {msg}")

    def log_err(self, msg: str):
        self.errors.append(f"❌ {msg}")
        self.ok = False

def banner(title: str):
    print("\\n" + "=" * 80)
    print(title)
    print("=" * 80)

def section_print(res: SectionResult):
    banner(f"[{res.name}]")
    for line in res.details:
        print(line)
    for line in res.warnings:
        print(line)
    for line in res.errors:
        print(line)
    print(f"\\n=> RESULT: {'PASS' if res.ok else 'FAIL'}")

def check_parquet(glob_pattern: str | None) -> SectionResult:
    res = SectionResult("Parquet schema", ok=True)
    if not glob_pattern:
        res.log_warn("No --parquet-glob provided. Skipping parquet checks.")
        return res
    if pd is None or pq is None:
        res.log_warn("pandas/pyarrow not installed; skipping parquet checks.")
        return res

    files = sorted(glob.glob(glob_pattern, recursive=True))
    if not files:
        res.log_warn(f"No parquet files matched: {glob_pattern}")
        return res

    sample = files[:3]
    cols_union: dict[str, str] = {}
    found_event_ts = False

    for f in sample:
        try:
            table = pq.read_table(f, columns=None)
            schema = {name: str(typ) for name, typ in zip(table.schema.names, table.schema.types)}
            res.log_ok(f"{os.path.basename(f)} -> {len(schema)} cols")
            for k, v in schema.items():
                cols_union[k] = v
            if "event_ts" in schema:
                found_event_ts = True
        except Exception as e:
            res.log_err(f"Failed to read schema of {f}: {e}")

    if not cols_union:
        res.log_warn("Could not build combined schema from samples.")
    else:
        keys_preview = ", ".join(sorted(cols_union.keys()))
        res.log_ok(f"Combined columns (sample): {keys_preview}")

    if found_event_ts:
        res.log_ok("Found 'event_ts' column in parquet schema.")
    else:
        res.log_err("Missing 'event_ts' in parquet schema (sample). Ensure your files include it.")

    return res

def check_redis(host: str | None, port: int | None, sample_acct: str | None) -> SectionResult:
    res = SectionResult("Redis serving features", ok=True)
    if redis is None:
        res.log_warn("redis library not installed; skipping Redis checks.")
        return res
    if not host or not port:
        res.log_warn("No --redis-host/--redis-port provided; skipping Redis checks.")
        return res

    try:
        r = redis.Redis(host=host, port=int(port), db=0, socket_timeout=2)
        pong = r.ping()
        if not pong:
            res.log_err("redis PING failed.")
            return res
        res.log_ok(f"Connected to Redis at {host}:{port}.")
    except Exception as e:
        res.log_err(f"Failed to connect Redis at {host}:{port}: {e}")
        return res

    try:
        pattern = "account_txn_stats:*"
        keys = r.keys(pattern)
        if not keys:
            res.log_warn(f"No keys match '{pattern}'. The updater may not have written yet.")
        else:
            k0 = keys[0].decode() if isinstance(keys[0], (bytes, bytearray)) else str(keys[0])
            val = r.get(k0)
            if val:
                try:
                    doc = json.loads(val)
                    fields = ", ".join(sorted(doc.keys()))
                    res.log_ok(f"Sample {k0} fields: {fields}")
                    expected = {"txn_count_1h","txn_sum_1h","zscore_amount","acct_age_days","device_diversity_7d"}
                    missing = expected - set(doc.keys())
                    extra = set(doc.keys()) - expected
                    if missing:
                        res.log_err(f"Missing fields in Redis doc: {sorted(missing)}")
                    else:
                        res.log_ok("All expected serving fields present in Redis document.")
                    if extra:
                        res.log_warn(f"Extra unexpected fields in Redis doc: {sorted(extra)}")
                except Exception as e:
                    res.log_err(f"Failed to parse JSON value at {k0}: {e}")
            else:
                res.log_warn(f"Key {k0} exists but has no value.")
    except Exception as e:
        res.log_err(f"Failed scanning Redis keys: {e}")

    if sample_acct:
        try:
            it = r.scan_iter(match=f"acct:{sample_acct}:b:*", count=10)
            found = next(it, None)
            if found:
                res.log_ok(f"Found minute-bucket key for {sample_acct}: {found.decode() if isinstance(found, bytes) else str(found)}")
            else:
                res.log_warn(f"No minute-bucket keys for account {sample_acct}.")
            h = r.hgetall(f"acct:{sample_acct}:welf")
            if h:
                res.log_ok(f"Found Welford stats for {sample_acct} (n={h.get(b'n',b'?').decode() if b'n' in h else '?'})")
            else:
                res.log_warn(f"No Welford stats for {sample_acct}.")
        except Exception as e:
            res.log_warn(f"Aux Redis keys check failed: {e}")

    return res

def check_feast(repo_path: str | None, fv_name: str | None) -> SectionResult:
    res = SectionResult("Feast repo", ok=True)
    if feast is None:
        res.log_warn("feast library not installed; skipping Feast checks.")
        return res
    if not repo_path:
        res.log_warn("No --feast-repo provided; skipping Feast checks.")
        return res

    try:
        from feast import FeatureStore  # type: ignore
        store = FeatureStore(repo_path=repo_path)
        res.log_ok(f"Opened Feast repo at {repo_path}.")
    except Exception as e:
        res.log_err(f"Failed to open Feast repo at {repo_path}: {e}")
        return res

    try:
        if fv_name:
            fv = store.get_feature_view(fv_name)
            res.log_ok(f"FeatureView '{fv_name}' loaded.")
            src = fv.source
            evt_col = getattr(src, "event_timestamp_column", None) or getattr(src, "timestamp_field", None)
            if evt_col == "event_ts":
                res.log_ok("FeatureView source uses event_timestamp_column='event_ts'.")
            else:
                res.log_err(f"FeatureView source event timestamp is '{evt_col}' (expected 'event_ts').")
            try:
                f_names = [f.name for f in fv.features]
            except Exception:
                try:
                    f_names = [f.name for f in fv.schema]  # type: ignore
                except Exception:
                    f_names = []
            if f_names:
                res.log_ok(f"FeatureView features: {sorted(f_names)}")
            else:
                res.log_warn("Could not read FeatureView feature names.")
        else:
            views = store.list_feature_views()
            res.log_ok(f"Available FeatureViews: {[v.name for v in views]}")
    except Exception as e:
        res.log_err(f"Feast inspection failed: {e}")

    return res

def check_mlflow(uri: str | None, model_name: str | None) -> SectionResult:
    res = SectionResult("MLflow model signature", ok=True)
    if mlflow is None:
        res.log_warn("mlflow not installed; skipping MLflow checks.")
        return res
    if not (uri and model_name):
        res.log_warn("No --mlflow-uri or --mlflow-model provided; skipping MLflow checks.")
        return res

    try:
        mlflow.set_tracking_uri(uri)
        client = mlflow.tracking.MlflowClient()
        versions = client.get_latest_versions(model_name)
        if not versions:
            res.log_warn(f"No registered versions for model '{model_name}'.")
            return res
        v = versions[0]
        model_uri = f"models:/{model_name}/{v.current_stage or v.version}"
        m = mlflow.pyfunc.load_model(model_uri)
        sig = m.metadata.get_input_schema()
        if not sig or not sig.inputs():
            res.log_warn("Model signature not found.")
            return res
        names = [col.name for col in sig.inputs()]
        res.log_ok(f"Model input columns: {names}")
        expected = ["txn_count_1h","txn_sum_1h","zscore_amount","acct_age_days","device_diversity_7d"]
        missing = [c for c in expected if c not in names]
        if missing:
            res.log_err(f"Model signature missing expected features: {missing}")
        else:
            res.log_ok("Model signature includes all expected features.")
    except Exception as e:
        res.log_err(f"MLflow inspection failed: {e}")

    return res

@dataclass
class SectionResultSimple:
    name: str
    ok: bool

def compare_layers(parquet_cols: set[str] | None,
                   redis_fields: set[str] | None,
                   feast_feats: set[str] | None,
                   model_inputs: set[str] | None):
    res = SectionResult("Cross-layer comparison", ok=True)
    expected = {"txn_count_1h","txn_sum_1h","zscore_amount","acct_age_days","device_diversity_7d"}
    layers = {
        "offline/parquet": parquet_cols,
        "online/redis": redis_fields,
        "feast/view": feast_feats,
        "mlflow/model": model_inputs,
    }
    for lname, cols in layers.items():
        if cols is None:
            res.log_warn(f"{lname}: skipped")
            continue
        missing = expected - cols
        extra = cols - expected
        if missing:
            res.log_err(f"{lname}: missing {sorted(missing)}")
        else:
            res.log_ok(f"{lname}: all expected features present")
        if extra:
            res.log_warn(f"{lname}: extra fields {sorted(extra)}")
    return res

def main():
    ap = argparse.ArgumentParser(description="Schema sync checker for event_ts & features.")
    ap.add_argument("--parquet-glob", default=None, help="Glob for parquet files to sample")
    ap.add_argument("--redis-host", default=None)
    ap.add_argument("--redis-port", type=int, default=None)
    ap.add_argument("--sample-account", default=None)
    ap.add_argument("--feast-repo", default=None)
    ap.add_argument("--feast-fv", default=None, help="FeatureView name to inspect")
    ap.add_argument("--mlflow-uri", default=None)
    ap.add_argument("--mlflow-model", default=None)
    args = ap.parse_args()

    parquet_res = check_parquet(args.parquet_glob)
    section_print(parquet_res)

    redis_res = check_redis(args.redis_host, args.redis_port, args.sample_account)
    section_print(redis_res)

    feast_res = check_feast(args.feast_repo, args.feast_fv)
    section_print(feast_res)

    mlflow_res = check_mlflow(args.mlflow_uri, args.mlflow_model)
    section_print(mlflow_res)

    parquet_cols: set[str] | None = None
    for d in parquet_res.details:
        if "Combined columns (sample):" in d:
            cols = d.split(":", 1)[1].strip()
            if cols:
                parquet_cols = set([c.strip() for c in cols.split(",") if c.strip()])
            break

    redis_fields: set[str] | None = None
    for d in redis_res.details:
        if "fields:" in d:
            cols = d.split("fields:", 1)[1].strip()
            redis_fields = set([c.strip() for c in cols.split(",") if c.strip()])
            break

    feast_feats: set[str] | None = None
    for d in feast_res.details:
        if "FeatureView features:" in d:
            part = d.split(":", 1)[1]
            try:
                as_list = json.loads(part.replace("'", '"'))
                feast_feats = set(as_list)
            except Exception:
                pass

    model_inputs: set[str] | None = None
    for d in mlflow_res.details:
        if "Model input columns:" in d:
            cols = d.split(":", 1)[1].strip()
            try:
                as_list = json.loads(cols.replace("'", '"'))
                model_inputs = set(as_list)
            except Exception:
                pass

    compare_res = compare_layers(parquet_cols, redis_fields, feast_feats, model_inputs)
    section_print(compare_res)

if __name__ == "__main__":
    main()
