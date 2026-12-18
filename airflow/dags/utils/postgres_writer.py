"""Postgres Serving publisher: writes Gold marts and lineage to Node D Postgres."""
from datetime import date, datetime, time, timedelta
import math
import os
import logging
from zoneinfo import ZoneInfo

import psycopg2
from psycopg2.extras import execute_batch
from utils.minio_client import get_duckdb_con, LAKE_BUCKET

logger = logging.getLogger(__name__)

PG_HOST = os.getenv("SERVING_PG_HOST", "100.122.2.11")
PG_PORT = int(os.getenv("SERVING_PG_PORT", "5432"))
PG_DB = os.getenv("SERVING_PG_DB", "serving")
PG_USER = os.getenv("SERVING_PG_USER", "app_writer")
PG_PASSWORD = os.getenv("SERVING_PG_PASSWORD", "change-me")

WIB = ZoneInfo("Asia/Jakarta")
PERIODIC_FORECASTS = {
    "daily": ("gold/marts/demand_forecast_daily.parquet", 1, 24),
    "weekly": ("gold/marts/demand_forecast_weekly.parquet", 7, 168),
}


def get_pg_connection():
    """Returns a psycopg2 connection to Postgres Serving on Node D."""
    return psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
        connect_timeout=10,
    )


def publish_forecast_test_to_postgres():
    """Publish the verified test export without changing any live rows."""
    with get_duckdb_con() as con:
        rows = con.execute("""
            SELECT ba, ts_utc, model_version, actual, predicted, abs_error
            FROM read_parquet(?)
        """, [f"s3://{LAKE_BUCKET}/gold/marts/forecast_test_accuracy.parquet"]).fetchall()
    if not rows:
        raise ValueError("No held-out forecast rows to publish")
    with get_pg_connection() as conn, conn.cursor() as cur:
        execute_batch(cur, """
            INSERT INTO serving.forecast_accuracy (ba, ts_utc, model_version, actual, predicted, abs_error)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (ba, ts_utc, model_version) DO UPDATE SET
                actual = EXCLUDED.actual, predicted = EXCLUDED.predicted, abs_error = EXCLUDED.abs_error
        """, rows, page_size=1000)
    return {"published_test_rows": len(rows)}


def _first(row: dict, *names: str):
    for name in names:
        if name in row and row[name] is not None:
            return row[name]
    raise ValueError(f"Periodic forecast is missing required column: {names[0]}")


def _period_start(value) -> datetime:
    if isinstance(value, datetime):
        return value.replace(tzinfo=WIB) if value.tzinfo is None else value.astimezone(WIB)
    if isinstance(value, date):
        return datetime.combine(value, time.min, tzinfo=WIB)
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return parsed.replace(tzinfo=WIB) if parsed.tzinfo is None else parsed.astimezone(WIB)


def _finite_nonnegative(value, field: str) -> float:
    number = float(value)
    if not math.isfinite(number) or number < 0:
        raise ValueError(f"Periodic forecast {field} must be finite and nonnegative")
    return number


def _read_periodic_forecast(horizon: str) -> list[tuple]:
    key, days, hours = PERIODIC_FORECASTS[horizon]
    with get_duckdb_con() as con:
        result = con.execute("SELECT * FROM read_parquet(?)", [f"s3://{LAKE_BUCKET}/{key}"])
        columns = [column[0].lower() for column in result.description]
        source_rows = [dict(zip(columns, values)) for values in result.fetchall()]

    rows = []
    for source in source_rows:
        average = _finite_nonnegative(
            _first(
                source, "predicted_avg_demand_mw", "predicted_average_mw",
                "predicted_avg_mw", "predicted_mean_mw", "predicted",
            ),
            "predicted_average_mw",
        )
        peak = _finite_nonnegative(
            _first(source, "predicted_peak_demand_mw", "predicted_peak_mw"),
            "predicted_peak_mw",
        )
        if peak < average:
            raise ValueError("Periodic forecast predicted_peak_mw must be at least predicted_average_mw")
        start = _period_start(_first(source, "period_start_wib", "date"))
        text_fields = [
            str(_first(source, "ba")),
            str(_first(source, "avg_model_name", "average_model_name", "model_name")),
            str(_first(source, "avg_model_version", "average_model_version", "model_version")),
            str(_first(source, "peak_model_name")),
            str(_first(source, "peak_model_version")),
            str(_first(source, "status")),
        ]
        if any(not value.strip() for value in text_fields):
            raise ValueError("Periodic forecast text fields must not be empty")
        generated_at = _period_start(_first(source, "generated_at", "predicted_at"))
        rows.append(
            (
                horizon,
                text_fields[0],
                start,
                start + timedelta(days=days),
                average,
                average * hours,
                peak,
                *text_fields[1:5],
                generated_at,
                text_fields[5],
            )
        )
    if not rows:
        raise ValueError(f"No {horizon} periodic forecast rows to publish")
    return rows


def publish_periodic_forecasts_to_postgres() -> dict:
    """Validate both periodic forecast marts, then atomically upsert them."""
    rows_by_horizon = {
        horizon: _read_periodic_forecast(horizon) for horizon in PERIODIC_FORECASTS
    }
    sql = """
        INSERT INTO serving.demand_forecast_periodic (
            horizon, ba, period_start_wib, period_end_wib,
            predicted_average_mw, predicted_total_mwh, predicted_peak_mw,
            avg_model_name, avg_model_version, peak_model_name, peak_model_version,
            generated_at, status
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (horizon, ba, period_start_wib) DO UPDATE SET
            period_end_wib = EXCLUDED.period_end_wib,
            predicted_average_mw = EXCLUDED.predicted_average_mw,
            predicted_total_mwh = EXCLUDED.predicted_total_mwh,
            predicted_peak_mw = EXCLUDED.predicted_peak_mw,
            avg_model_name = EXCLUDED.avg_model_name,
            avg_model_version = EXCLUDED.avg_model_version,
            peak_model_name = EXCLUDED.peak_model_name,
            peak_model_version = EXCLUDED.peak_model_version,
            generated_at = EXCLUDED.generated_at,
            status = EXCLUDED.status
        WHERE serving.demand_forecast_periodic.generated_at <= EXCLUDED.generated_at
    """
    with get_pg_connection() as conn, conn.cursor() as cur:
        for rows in rows_by_horizon.values():
            execute_batch(cur, sql, rows, page_size=1000)
    counts = {horizon: len(rows) for horizon, rows in rows_by_horizon.items()}
    return {"status": "published", **counts, "total_published": sum(counts.values())}


def publish_gold_to_postgres(dag_id: str, run_id: str) -> dict:
    """Reads Gold Parquet from MinIO and upserts into Postgres Serving tables."""
    con = get_duckdb_con()
    
    con.execute(f"CREATE OR REPLACE TEMP TABLE demand_src AS SELECT * FROM read_parquet('s3://{LAKE_BUCKET}/gold/marts/demand_hourly.parquet');")
    demand_rows = con.execute("SELECT ba, ts_utc, demand_mwh FROM demand_src").fetchall()
    
    con.execute(f"CREATE OR REPLACE TEMP TABLE gen_src AS SELECT * FROM read_parquet('s3://{LAKE_BUCKET}/gold/marts/generation_mix.parquet');")
    gen_rows = con.execute("SELECT ba, ts_utc, fuel_type, generation_mwh, is_renewable FROM gen_src").fetchall()

    logger.info("Publishing %d demand rows and %d generation rows to Postgres...", len(demand_rows), len(gen_rows))

    with get_pg_connection() as conn:
        with conn.cursor() as cur:
            # 1. Populate serving.dim_time from timestamps
            cur.execute("""
                INSERT INTO serving.dim_time (ts_utc, date, hour, dow, is_us_holiday)
                SELECT DISTINCT
                    ts,
                    ts::date,
                    EXTRACT(HOUR FROM ts)::smallint,
                    EXTRACT(DOW FROM ts)::smallint,
                    FALSE
                FROM UNNEST(%s::timestamptz[]) AS ts
                ON CONFLICT (ts_utc) DO NOTHING;
            """, ([r[1] for r in demand_rows],))

            # 2. Upsert serving.demand_hourly
            demand_sql = """
                INSERT INTO serving.demand_hourly (ba, ts_utc, demand_mwh)
                VALUES (%s, %s, %s)
                ON CONFLICT (ba, ts_utc) 
                DO UPDATE SET demand_mwh = EXCLUDED.demand_mwh;
            """
            execute_batch(cur, demand_sql, demand_rows, page_size=1000)

            # 3. Upsert serving.generation_mix
            gen_sql = """
                INSERT INTO serving.generation_mix (ba, ts_utc, fuel_type, generation_mwh, is_renewable)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (ba, ts_utc, fuel_type)
                DO UPDATE SET 
                    generation_mwh = EXCLUDED.generation_mwh,
                    is_renewable = EXCLUDED.is_renewable;
            """
            execute_batch(cur, gen_sql, gen_rows, page_size=1000)

            # 4. Log Data Lineage into meta.lineage
            total_published = len(demand_rows) + len(gen_rows)
            lineage_sql = """
                INSERT INTO meta.lineage (source, target, dag_id, run_id, row_count, dq_pass)
                VALUES (%s, %s, %s, %s, %s, %s);
            """
            cur.execute(lineage_sql, ("minio:lake/gold", "postgres:serving", dag_id, run_id, total_published, True))

        conn.commit()

    logger.info("Successfully published %d total rows to Postgres Serving and recorded lineage.", total_published)
    return {
        "status": "published",
        "demand_rows": len(demand_rows),
        "generation_rows": len(gen_rows),
        "total_published": total_published,
    }
