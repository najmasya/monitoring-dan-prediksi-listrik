CREATE SCHEMA IF NOT EXISTS stream;    -- hasil inference real-time
CREATE SCHEMA IF NOT EXISTS serving;   -- gold marts (dipublish Airflow)
CREATE SCHEMA IF NOT EXISTS meta;      -- catalog + lineage

CREATE TABLE stream.fact_prediction (
  input_record_id TEXT        NOT NULL,
  model_version   TEXT        NOT NULL,
  predicted_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  event_ts        TIMESTAMPTZ,
  target_ts       TIMESTAMPTZ,
  input_value     DOUBLE PRECISION,
  value           DOUBLE PRECISION,
  latency_ms      DOUBLE PRECISION,
  status          TEXT        NOT NULL CHECK (status IN ('ok','error','fallback')),
  error_message   TEXT,
  PRIMARY KEY (input_record_id, model_version)
);
CREATE INDEX ix_fact_prediction_at ON stream.fact_prediction (predicted_at DESC);
CREATE INDEX ix_fact_prediction_target ON stream.fact_prediction (target_ts);
CREATE INDEX ix_fact_prediction_status ON stream.fact_prediction (status);

CREATE TABLE serving.dim_time (
  ts_utc TIMESTAMPTZ PRIMARY KEY, date DATE, hour SMALLINT, dow SMALLINT, is_us_holiday BOOLEAN
);
CREATE TABLE serving.demand_hourly (
  ba TEXT NOT NULL, ts_utc TIMESTAMPTZ NOT NULL, demand_mwh DOUBLE PRECISION,
  PRIMARY KEY (ba, ts_utc)
);
CREATE TABLE serving.generation_mix (
  ba TEXT NOT NULL, ts_utc TIMESTAMPTZ NOT NULL, fuel_type TEXT NOT NULL,
  generation_mwh DOUBLE PRECISION, is_renewable BOOLEAN,
  PRIMARY KEY (ba, ts_utc, fuel_type)
);
CREATE TABLE serving.forecast_accuracy (
  ba TEXT NOT NULL, ts_utc TIMESTAMPTZ NOT NULL, model_version TEXT NOT NULL,
  actual DOUBLE PRECISION, predicted DOUBLE PRECISION, abs_error DOUBLE PRECISION,
  PRIMARY KEY (ba, ts_utc, model_version)
);
CREATE TABLE meta.catalog (
  table_name TEXT PRIMARY KEY, description TEXT, owner TEXT, updated_at TIMESTAMPTZ DEFAULT now()
);
CREATE TABLE meta.lineage (
  id BIGSERIAL PRIMARY KEY, source TEXT, target TEXT, dag_id TEXT, run_id TEXT,
  row_count BIGINT, dq_pass BOOLEAN, published_at TIMESTAMPTZ DEFAULT now()
);

-- app_writer: tulis (inference + publish gold)
GRANT USAGE, CREATE ON SCHEMA stream, serving, meta TO app_writer;
GRANT ALL ON ALL TABLES IN SCHEMA stream, serving, meta TO app_writer;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA meta TO app_writer;
-- serving_ro: baca saja (Serving API)
GRANT USAGE ON SCHEMA stream, serving, meta TO serving_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA stream, serving, meta TO serving_ro;
ALTER DEFAULT PRIVILEGES FOR ROLE app_writer IN SCHEMA stream, serving, meta GRANT SELECT ON TABLES TO serving_ro;
