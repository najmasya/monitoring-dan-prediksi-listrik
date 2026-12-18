ALTER TABLE stream.fact_prediction
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    ADD COLUMN IF NOT EXISTS event_ts TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS target_ts TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS input_value DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS latency_ms DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS error_message TEXT;

CREATE INDEX IF NOT EXISTS ix_fact_prediction_target ON stream.fact_prediction (target_ts);
CREATE INDEX IF NOT EXISTS ix_fact_prediction_status ON stream.fact_prediction (status);
