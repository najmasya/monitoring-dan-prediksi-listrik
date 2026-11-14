-- Skema serving layer (data Gold + streaming + hasil ML)
-- Catatan: role api_ro dibuat di 01-init.sh (dijalankan lebih dulu).
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS stream;
CREATE SCHEMA IF NOT EXISTS ml;

-- Data Gold dari batch (EIA region-data)
CREATE TABLE IF NOT EXISTS gold.electricity_demand (
  period          timestamptz NOT NULL,
  respondent      text        NOT NULL,
  respondent_name text,
  type            text        NOT NULL,   -- D=demand, DF=day-ahead forecast, NG=net generation, TI=interchange
  value_mwh       numeric,
  ingested_at     timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (period, respondent, type)
);
CREATE INDEX IF NOT EXISTS idx_demand_resp_period ON gold.electricity_demand (respondent, period DESC);

-- Event streaming (deduplikasi lewat PK event_id)
CREATE TABLE IF NOT EXISTS stream.events (
  event_id    text PRIMARY KEY,
  period      timestamptz NOT NULL,
  respondent  text        NOT NULL,
  type        text        NOT NULL,
  value_mwh   numeric,
  received_at timestamptz NOT NULL DEFAULT now()
);

-- Dead Letter Queue
CREATE TABLE IF NOT EXISTS stream.dead_letter (
  id         bigserial PRIMARY KEY,
  topic      text,
  payload    jsonb,
  error      text,
  created_at timestamptz NOT NULL DEFAULT now()
);

-- Hasil prediksi ML
CREATE TABLE IF NOT EXISTS ml.forecasts (
  respondent  text        NOT NULL,
  period      timestamptz NOT NULL,
  yhat_mwh    numeric     NOT NULL,
  model_run   text,
  created_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (respondent, period)
);

-- Hak akses read-only untuk API
GRANT USAGE ON SCHEMA gold, stream, ml TO api_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA gold, stream, ml TO api_ro;
ALTER DEFAULT PRIVILEGES IN SCHEMA gold, stream, ml GRANT SELECT ON TABLES TO api_ro;
