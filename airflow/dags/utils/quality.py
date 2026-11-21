"""Data Quality Gate module: executes tests, generates reports, and enforces publish thresholds."""
import os
import json
import logging
from datetime import datetime
from utils.minio_client import get_duckdb_con, get_s3_client, LAKE_BUCKET, DQ_BUCKET
from utils.alert import send_telegram_alert

logger = logging.getLogger(__name__)

DQ_FAIL_THRESHOLD = float(os.getenv("DQ_FAIL_THRESHOLD", "0.95"))


def evaluate_data_quality(run_id: str = "manual_run") -> dict:
    """Executes Data Quality rules across Gold and Silver marts.
    
    Generates a DQ report JSON, uploads to MinIO dq-reports, and enforces the threshold.
    """
    con = get_duckdb_con()
    s3 = get_s3_client()
    now_str = datetime.utcnow().isoformat()
    
    checks = []

    # 1. Quality Checks on Gold demand_hourly
    try:
        con.execute(f"CREATE OR REPLACE TEMP TABLE gold_demand AS SELECT * FROM read_parquet('s3://{LAKE_BUCKET}/gold/marts/demand_hourly.parquet');")
        
        row_count = con.execute("SELECT COUNT(*) FROM gold_demand").fetchone()[0]
        checks.append({
            "table": "gold.demand_hourly",
            "check": "row_count_greater_than_zero",
            "passed": row_count > 0,
            "metric": row_count,
        })

        null_ts = con.execute("SELECT COUNT(*) FROM gold_demand WHERE ts_utc IS NULL").fetchone()[0]
        checks.append({
            "table": "gold.demand_hourly",
            "check": "null_timestamp_check",
            "passed": null_ts == 0,
            "metric": null_ts,
        })

        invalid_demand = con.execute("SELECT COUNT(*) FROM gold_demand WHERE demand_mwh IS NULL OR demand_mwh < 0").fetchone()[0]
        checks.append({
            "table": "gold.demand_hourly",
            "check": "valid_positive_demand_range",
            "passed": invalid_demand == 0,
            "metric": invalid_demand,
        })

        dup_keys = con.execute("""
            SELECT COUNT(*) FROM (
                SELECT ba, ts_utc, COUNT(*) AS cnt 
                FROM gold_demand 
                GROUP BY ba, ts_utc 
                HAVING COUNT(*) > 1
            )
        """).fetchone()[0]
        checks.append({
            "table": "gold.demand_hourly",
            "check": "uniqueness_primary_key",
            "passed": dup_keys == 0,
            "metric": dup_keys,
        })

    except Exception as exc:
        logger.error("Failed executing DQ checks on gold_demand: %s", exc)
        checks.append({
            "table": "gold.demand_hourly",
            "check": "table_accessible",
            "passed": False,
            "error": str(exc),
        })

    # 2. Quality Checks on Gold generation_mix
    try:
        con.execute(f"CREATE OR REPLACE TEMP TABLE gold_gen AS SELECT * FROM read_parquet('s3://{LAKE_BUCKET}/gold/marts/generation_mix.parquet');")
        
        gen_count = con.execute("SELECT COUNT(*) FROM gold_gen").fetchone()[0]
        checks.append({
            "table": "gold.generation_mix",
            "check": "row_count_greater_than_zero",
            "passed": gen_count > 0,
            "metric": gen_count,
        })

        invalid_gen = con.execute("SELECT COUNT(*) FROM gold_gen WHERE generation_mwh IS NULL OR generation_mwh < 0").fetchone()[0]
        checks.append({
            "table": "gold.generation_mix",
            "check": "valid_positive_generation_range",
            "passed": invalid_gen == 0,
            "metric": invalid_gen,
        })
    except Exception as exc:
        logger.error("Failed executing DQ checks on gold_gen: %s", exc)
        checks.append({
            "table": "gold.generation_mix",
            "check": "table_accessible",
            "passed": False,
            "error": str(exc),
        })

    total_checks = len(checks)
    passed_checks = sum(1 for c in checks if c["passed"])
    pass_ratio = passed_checks / total_checks if total_checks > 0 else 0.0
    gate_passed = pass_ratio >= DQ_FAIL_THRESHOLD

    report = {
        "run_id": run_id,
        "evaluated_at": now_str,
        "threshold": DQ_FAIL_THRESHOLD,
        "total_checks": total_checks,
        "passed_checks": passed_checks,
        "pass_ratio": round(pass_ratio, 4),
        "gate_passed": gate_passed,
        "details": checks,
    }

    # Upload Report JSON to MinIO dq-reports bucket
    date_prefix = datetime.utcnow().strftime("%Y-%m-%d")
    report_key = f"reports/{date_prefix}/run_{run_id}.json"
    try:
        s3.put_object(
            Bucket=DQ_BUCKET,
            Key=report_key,
            Body=json.dumps(report, indent=2),
            ContentType="application/json",
        )
        logger.info("Uploaded DQ report to s3://%s/%s", DQ_BUCKET, report_key)
    except Exception as exc:
        logger.warning("Failed uploading DQ report to MinIO: %s", exc)

    if not gate_passed:
        err_msg = (
            f"❌ *Data Quality Gate Failed!*\n"
            f"• Pass Ratio: `{pass_ratio:.2%}` (Threshold: `{DQ_FAIL_THRESHOLD:.2%}`)\n"
            f"• Passed: `{passed_checks}/{total_checks}` checks\n"
            f"Publishing to Postgres Serving is blocked!"
        )
        send_telegram_alert(err_msg)
        raise RuntimeError(err_msg)

    logger.info("Data Quality Gate PASSED with pass ratio %.2f", pass_ratio)
    return report
