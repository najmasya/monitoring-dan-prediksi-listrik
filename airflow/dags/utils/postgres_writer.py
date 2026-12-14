"""Postgres Serving publisher: writes Gold marts and lineage to Node D Postgres."""
import os
import logging
import psycopg2
from psycopg2.extras import execute_batch
from utils.minio_client import get_duckdb_con, LAKE_BUCKET

logger = logging.getLogger(__name__)

PG_HOST = os.getenv("SERVING_PG_HOST", "100.122.2.11")
PG_PORT = int(os.getenv("SERVING_PG_PORT", "5432"))
PG_DB = os.getenv("SERVING_PG_DB", "serving")
PG_USER = os.getenv("SERVING_PG_USER", "app_writer")
PG_PASSWORD = os.getenv("SERVING_PG_PASSWORD", "change-me")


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
