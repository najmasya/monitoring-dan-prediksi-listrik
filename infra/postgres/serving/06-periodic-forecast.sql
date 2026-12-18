-- Existing volumes: apply as the serving table owner, for example:
-- psql "$SERVING_DATABASE_URL" -v ON_ERROR_STOP=1 -f infra/postgres/serving/06-periodic-forecast.sql
-- New volumes run this file automatically from /docker-entrypoint-initdb.d.
BEGIN;

CREATE TABLE IF NOT EXISTS serving.demand_forecast_periodic (
    horizon                TEXT             NOT NULL CHECK (horizon IN ('daily', 'weekly')),
    ba                     TEXT             NOT NULL,
    period_start_wib       TIMESTAMPTZ      NOT NULL,
    period_end_wib         TIMESTAMPTZ      NOT NULL,
    predicted_average_mw   DOUBLE PRECISION NOT NULL CHECK (
        predicted_average_mw >= 0 AND predicted_average_mw < 'Infinity'::float8
    ),
    predicted_total_mwh    DOUBLE PRECISION NOT NULL CHECK (
        predicted_total_mwh >= 0 AND predicted_total_mwh < 'Infinity'::float8
    ),
    predicted_peak_mw      DOUBLE PRECISION NOT NULL CHECK (
        predicted_peak_mw >= predicted_average_mw AND predicted_peak_mw < 'Infinity'::float8
    ),
    avg_model_name         TEXT             NOT NULL,
    avg_model_version      TEXT             NOT NULL,
    peak_model_name        TEXT             NOT NULL,
    peak_model_version     TEXT             NOT NULL,
    generated_at           TIMESTAMPTZ      NOT NULL,
    status                 TEXT             NOT NULL,
    PRIMARY KEY (horizon, ba, period_start_wib),
    CHECK (period_end_wib > period_start_wib)
);

CREATE INDEX IF NOT EXISTS ix_demand_forecast_periodic_latest
    ON serving.demand_forecast_periodic (horizon, ba, period_start_wib DESC, generated_at DESC);

GRANT SELECT, INSERT, UPDATE, DELETE ON serving.demand_forecast_periodic TO app_writer;
GRANT SELECT ON serving.demand_forecast_periodic TO serving_ro;

COMMIT;
