"""Gold layer transformations: aggregate analytical marts and generate ML training features."""
import logging
from utils.minio_client import get_duckdb_con, LAKE_BUCKET

logger = logging.getLogger(__name__)


def transform_silver_to_gold() -> dict:
    """Transforms Silver tables into Gold analytical marts and ML features using DuckDB."""
    con = get_duckdb_con()
    silver_source = f"s3://{LAKE_BUCKET}/silver/all_metrics/data.parquet"

    logger.info("Reading Silver clean data from %s", silver_source)

    try:
        con.execute(f"""
            CREATE OR REPLACE TEMP TABLE silver_data AS
            SELECT * FROM read_parquet('{silver_source}');
        """)
    except Exception as exc:
        logger.error("Failed to load silver data for Gold transformation: %s", exc)
        return {"status": "failed", "error": str(exc), "demand_rows": 0, "gen_rows": 0}

    # 1. Gold Mart: demand_hourly
    con.execute("""
        CREATE OR REPLACE TEMP TABLE mart_demand_hourly AS
        SELECT
            ba,
            ts_utc,
            value_mwh AS demand_mwh
        FROM silver_data
        WHERE metric_type IN ('D', 'DEMAND')
        ORDER BY ba, ts_utc;
    """)
    demand_count = con.execute("SELECT COUNT(*) FROM mart_demand_hourly").fetchone()[0]
    gold_demand_target = f"s3://{LAKE_BUCKET}/gold/marts/demand_hourly.parquet"
    con.execute(f"COPY mart_demand_hourly TO '{gold_demand_target}' (FORMAT PARQUET);")
    logger.info("Saved %d rows to Gold demand_hourly mart", demand_count)

    # 2. Gold Mart: generation_mix
    con.execute("""
        CREATE OR REPLACE TEMP TABLE mart_generation_mix AS
        SELECT
            ba,
            ts_utc,
            metric_type AS fuel_type,
            value_mwh AS generation_mwh,
            CASE 
                WHEN metric_type IN ('SUN', 'WND', 'WAT', 'SOLAR', 'WIND', 'HYDRO', 'GEOTHERMAL', 'BIOMASS') THEN TRUE
                ELSE FALSE
            END AS is_renewable
        FROM silver_data
        WHERE metric_type NOT IN ('D', 'DEMAND')
        ORDER BY ba, ts_utc, fuel_type;
    """)
    gen_count = con.execute("SELECT COUNT(*) FROM mart_generation_mix").fetchone()[0]
    gold_gen_target = f"s3://{LAKE_BUCKET}/gold/marts/generation_mix.parquet"
    con.execute(f"COPY mart_generation_mix TO '{gold_gen_target}' (FORMAT PARQUET);")
    logger.info("Saved %d rows to Gold generation_mix mart", gen_count)

    # 3. Feature Store: lag features, calendar features, rolling stats
    con.execute("""
        CREATE OR REPLACE TEMP TABLE features_demand AS
        WITH base AS (
            SELECT
                ba,
                ts_utc,
                demand_mwh,
                EXTRACT(hour FROM ts_utc) AS hour_of_day,
                EXTRACT(dow FROM ts_utc) AS day_of_week,
                CASE WHEN EXTRACT(dow FROM ts_utc) IN (0, 6) THEN 1 ELSE 0 END AS is_weekend
            FROM mart_demand_hourly
        )
        SELECT
            ba,
            ts_utc,
            demand_mwh,
            hour_of_day,
            day_of_week,
            is_weekend,
            LAG(demand_mwh, 1) OVER (PARTITION BY ba ORDER BY ts_utc) AS lag_1h,
            LAG(demand_mwh, 24) OVER (PARTITION BY ba ORDER BY ts_utc) AS lag_24h,
            LAG(demand_mwh, 168) OVER (PARTITION BY ba ORDER BY ts_utc) AS lag_168h,
            AVG(demand_mwh) OVER (
                PARTITION BY ba ORDER BY ts_utc 
                ROWS BETWEEN 24 PRECEDING AND 1 PRECEDING
            ) AS rolling_mean_24h
        FROM base;
    """)
    features_target = f"s3://{LAKE_BUCKET}/gold/features/demand_training.parquet"
    con.execute(f"COPY features_demand TO '{features_target}' (FORMAT PARQUET);")
    logger.info("Saved ML features to %s", features_target)

    return {
        "status": "success",
        "demand_rows": demand_count,
        "generation_rows": gen_count,
        "features_target": features_target,
    }
