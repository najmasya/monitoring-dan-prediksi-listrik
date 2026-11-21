from __future__ import annotations

import datetime
import json
import os

from airflow.decorators import dag, task
from airflow.models import Variable
import requests

DEFAULT_NODE_A_IP = os.getenv("NODE_A_TS_IP", "127.0.0.1")
BATCH_INGEST_URL = os.getenv("BATCH_INGEST_URL", f"http://{DEFAULT_NODE_A_IP}:8081")
JOB_RUNNER_TOKEN = os.getenv("JOB_RUNNER_TOKEN", "dev-secret-token-123456")

DEFAULT_ARGS = {
    "owner": "node-a-ingest",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": datetime.timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": datetime.timedelta(minutes=10),
}

@dag(
    dag_id="dag_batch_ingestion",
    default_args=DEFAULT_ARGS,
    description="Pipeline batch ingestion terjadwal dari Electricity Maps ke Bronze Lake",
    schedule="@daily",
    start_date=datetime.datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["ingestion", "bronze", "node-a", "electricity_maps"],
)
def batch_ingestion_pipeline():
    @task
    def check_ingest_service_health() -> str:

        url = f"{BATCH_INGEST_URL.rstrip('/')}/health"
        resp = requests.get(url, timeout=10)
        resp.raise_for_status()
        data = resp.json()
        if data.get("status") != "ok":
            raise RuntimeError(f"Service batch_ingest tidak sehat: {data}")
        return "healthy"

    @task
    def trigger_batch_run(
        health_status: str,
        data_interval_start: datetime.datetime | None = None,
        data_interval_end: datetime.datetime | None = None,
    ) -> dict[str, Any]:

        url = f"{BATCH_INGEST_URL.rstrip('/')}/run"
        token = Variable.get("JOB_RUNNER_TOKEN", default_var=JOB_RUNNER_TOKEN)

        start_str = data_interval_start.isoformat() if data_interval_start else None
        end_str = data_interval_end.isoformat() if data_interval_end else None

        payload = {
            "dataset": "all",
            "start_date": start_str,
            "end_date": end_str,
        }
        headers = {
            "X-Token": token,
            "Content-Type": "application/json",
        }

        resp = requests.post(url, json=payload, headers=headers, timeout=60)
        resp.raise_for_status()
        return resp.json()

    @task
    def verify_ingestion_manifest(result: dict[str, Any]) -> str:

        if result.get("status") != "success":
            raise ValueError(f"Batch ingestion gagal: {result}")

        total_rows = result.get("total_rows_ingested", 0)
        batch_id = result.get("batch_id")
        datasets = result.get("datasets_processed", [])

        if total_rows <= 0:
            raise ValueError(f"Batch {batch_id} tidak menghasilkan data (row_count=0)")

        return f"Batch {batch_id} berhasil di-ingest ({total_rows} baris untuk dataset {datasets})"

    health = check_ingest_service_health()
    run_res = trigger_batch_run(health)
    verify_ingestion_manifest(run_res)

dag_instance = batch_ingestion_pipeline()
