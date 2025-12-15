#init/sql/001_edd_casebook.sql
CREATE TABLE IF NOT EXISTS dim_account(
  account_id TEXT PRIMARY KEY,
  customer_id TEXT,
  branch_code TEXT,
  created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dim_device(
  device_id TEXT PRIMARY KEY,
  device_fingerprint TEXT,
  first_seen_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS edd_exception_event(
  event_id TEXT PRIMARY KEY,
  event_ts TIMESTAMPTZ NOT NULL,
  account_id TEXT NOT NULL REFERENCES dim_account(account_id),
  amount NUMERIC(18,2),
  currency TEXT,
  device_id TEXT REFERENCES dim_device(device_id),
  geo_velocity_kmph DOUBLE PRECISION,
  geo_velocity_flag BOOLEAN DEFAULT FALSE,
  device_change_ratio_7d DOUBLE PRECISION,
  device_change_flag BOOLEAN DEFAULT FALSE,
  risk_score DOUBLE PRECISION,
  rule_hits JSONB,
  features JSONB,
  decision TEXT,
  reason_codes TEXT[],
  created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_event_account_ts
  ON edd_exception_event(account_id, event_ts DESC);

