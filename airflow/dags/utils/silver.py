"""Silver layer transformations: cleanse, deduplicate, convert time to UTC, and quarantine invalid rows."""
import logging
from datetime import datetime
from utils.minio_client import get_duckdb_con, LAKE_BUCKET, QUARANTINE_BUCKET
from utils.bronze import list_bronze_files

logger = logging.getLogger(__name__)


def transform_bronze_to_silver(execution_date: str = None) -> dict:
    """Transforms raw bronze files into clean Silver Parquet tables using DuckDB.
    
    Quarantines any invalid/corrupted records into the quarantine bucket.
    """
    con = get_duckdb_con()
    
    files = list_bronze_files(prefix="bronze/electricity_maps/")
    if not files:
        files = [f for f in list_bronze_files() if "/open_meteo/" not in f]
    if not files:
        err = f"Tidak ada berkas di s3://{LAKE_BUCKET}/bronze/!"
        logger.error(err)
        raise ValueError(err)

    parquet_files = [f for f in files if f.endswith(".parquet")]
    csv_files = [f for f in files if f.endswith(".csv")]

    loaded = False
    if parquet_files:
        try:
            con.execute("CREATE OR REPLACE TEMP TABLE raw_bronze AS SELECT * FROM read_parquet(?, union_by_name=true);", [parquet_files])
            loaded = True
            logger.info("Successfully loaded %d bronze Parquet files", len(parquet_files))
        except Exception as exc:
            logger.warning("Error reading parquet files: %s", exc)

    if not loaded and csv_files:
        try:
            con.execute("CREATE OR REPLACE TEMP TABLE raw_bronze AS SELECT * FROM read_csv(?, union_by_name=true, header=true, auto_detect=true);", [csv_files])
            loaded = True
            logger.info("Successfully loaded %d bronze CSV files", len(csv_files))
        except Exception as exc:
            logger.error("Error reading csv files: %s", exc)
            raise ValueError(f"Gagal membaca file CSV di bronze: {exc}")

    if not loaded:
        raise ValueError(f"Tidak ditemukan file .parquet atau .csv valid di bronze. Daftar file: {files}")

    columns = [col[0] for col in con.execute("DESCRIBE raw_bronze").fetchall()]
    logger.info("Raw bronze columns: %s", columns)

    ba_col = "zone" if "zone" in columns else ("respondent" if "respondent" in columns else ("ba" if "ba" in columns else "'US48'"))
    time_col = "datetime" if "datetime" in columns else ("period" if "period" in columns else ("timestamp" if "timestamp" in columns else "now()"))
    val_col = "total_load_mw" if "total_load_mw" in columns else ("value" if "value" in columns else ("demand_mw" if "demand_mw" in columns else "0.0"))
    type_col = "type" if "type" in columns else "'DEMAND'"

    # 1. Quarantine invalid records
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE quarantined_records AS
        SELECT 
            *,
            current_timestamp AS quarantined_at,
            CASE 
                WHEN {val_col} IS NULL THEN 'NULL_VALUE'
                WHEN CAST({val_col} AS DOUBLE) < 0 THEN 'NEGATIVE_VALUE'
                WHEN {time_col} IS NULL THEN 'NULL_TIMESTAMP'
                ELSE 'UNKNOWN_ANOMALY'
            END AS quarantine_reason
        FROM raw_bronze
        WHERE {val_col} IS NULL 
           OR TRY_CAST({val_col} AS DOUBLE) < 0 
           OR {time_col} IS NULL;
    """)

    quarantine_count = con.execute("SELECT COUNT(*) FROM quarantined_records").fetchone()[0]
    if quarantine_count > 0:
        logger.warning("Detected %d invalid records. Writing to quarantine silo...", quarantine_count)
        now_str = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        quarantine_target = f"s3://{QUARANTINE_BUCKET}/silver_rejected/rejected_{now_str}.parquet"
        con.execute(f"COPY quarantined_records TO '{quarantine_target}' (FORMAT PARQUET);")

    # 2. Extract both Demand and Generation Mix into Silver
    fuel_candidates = ["coal", "solar", "wind", "hydro", "gas", "geothermal", "biomass", "oil"]
    mix_unpivot = []
    for fuel in fuel_candidates:
        col = f"mix_{fuel}"
        if col in columns:
            mix_unpivot.append(f"""
                SELECT
                    UPPER(TRIM(CAST({ba_col} AS VARCHAR))) AS ba,
                    TRY_CAST({time_col} AS TIMESTAMP) AS ts_utc,
                    '{fuel.upper()}' AS metric_type,
                    CAST({col} AS DOUBLE) AS value_mwh
                FROM raw_bronze
                WHERE {col} IS NOT NULL AND TRY_CAST({col} AS DOUBLE) >= 0 AND {time_col} IS NOT NULL
            """)

    if mix_unpivot:
        all_metrics_sql = f"""
            SELECT
                UPPER(TRIM(CAST({ba_col} AS VARCHAR))) AS ba,
                TRY_CAST({time_col} AS TIMESTAMP) AS ts_utc,
                UPPER(TRIM(CAST({type_col} AS VARCHAR))) AS metric_type,
                CAST({val_col} AS DOUBLE) AS value_mwh
            FROM raw_bronze
            WHERE {val_col} IS NOT NULL 
              AND TRY_CAST({val_col} AS DOUBLE) >= 0
              AND {time_col} IS NOT NULL
            UNION ALL
            {" UNION ALL ".join(mix_unpivot)}
        """
    else:
        all_metrics_sql = f"""
            SELECT
                UPPER(TRIM(CAST({ba_col} AS VARCHAR))) AS ba,
                TRY_CAST({time_col} AS TIMESTAMP) AS ts_utc,
                UPPER(TRIM(CAST({type_col} AS VARCHAR))) AS metric_type,
                CAST({val_col} AS DOUBLE) AS value_mwh
            FROM raw_bronze
            WHERE {val_col} IS NOT NULL 
              AND TRY_CAST({val_col} AS DOUBLE) >= 0
              AND {time_col} IS NOT NULL
        """

    # Deduplicate and cleanse valid records
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE clean_silver AS
        WITH parsed AS (
            {all_metrics_sql}
        )
        SELECT 
            ba,
            ts_utc,
            metric_type,
            value_mwh
        FROM parsed
        QUALIFY ROW_NUMBER() OVER (PARTITION BY ba, ts_utc, metric_type ORDER BY ts_utc DESC) = 1;
    """)

    silver_count = con.execute("SELECT COUNT(*) FROM clean_silver").fetchone()[0]
    logger.info("Clean silver records count: %d", silver_count)

    silver_target = f"s3://{LAKE_BUCKET}/silver/all_metrics/data.parquet"
    con.execute(f"COPY clean_silver TO '{silver_target}' (FORMAT PARQUET);")

    return {
        "status": "success",
        "silver_rows": silver_count,
        "quarantined_rows": quarantine_count,
        "silver_target": silver_target,
    }
