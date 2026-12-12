-- Also apply this migration as the serving table owner on existing volumes,
-- before deploying the live inference writer. Init scripts only run on new volumes.
BEGIN;

ALTER TABLE serving.demand_hourly
    ADD COLUMN IF NOT EXISTS live_observed_at TIMESTAMPTZ;

CREATE OR REPLACE FUNCTION serving.preserve_live_demand()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- The Airflow upsert only sets demand_mwh, so NEW carries the old marker.
    -- Skip those updates, identical observation retries, and older observations.
    IF TG_OP = 'UPDATE' AND OLD.live_observed_at IS NOT NULL
       AND (NEW.live_observed_at IS NULL OR NEW.live_observed_at <= OLD.live_observed_at) THEN
        RETURN NULL;
    END IF;
    IF NEW.live_observed_at IS NOT NULL AND
       (NEW.demand_mwh IS NULL OR NOT (NEW.demand_mwh >= 0 AND NEW.demand_mwh < 'Infinity'::float8)) THEN
        RAISE EXCEPTION 'Live demand must be finite and nonnegative' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE TRIGGER preserve_live_demand
    BEFORE INSERT OR UPDATE ON serving.demand_hourly
    FOR EACH ROW EXECUTE FUNCTION serving.preserve_live_demand();

COMMIT;
