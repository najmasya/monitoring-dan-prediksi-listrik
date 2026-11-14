"""DAG uji: memastikan Node B dapat menjangkau semua service lintas laptop."""
import os
from datetime import datetime

import requests
from airflow.decorators import dag, task

TARGETS = {
    "batch_ingest": os.getenv("BATCH_INGEST_URL", "") + "/health",
    "trainer": os.getenv("TRAINER_URL", "") + "/health",
    "mlflow": os.getenv("MLFLOW_TRACKING_URI", "") + "/health",
    "inference_api": os.getenv("INFERENCE_URL", "") + "/health",
    "minio": os.getenv("MINIO_ENDPOINT", "") + "/minio/health/live",
}


@dag(schedule=None, start_date=datetime(2025, 1, 1), catchup=False, tags=["smoke"])
def smoke_connectivity():
    @task
    def check():
        bad = {}
        for name, url in TARGETS.items():
            try:
                requests.get(url, timeout=5).raise_for_status()
            except Exception as exc:  # noqa: BLE001
                bad[name] = str(exc)
        if bad:
            raise RuntimeError(f"Unreachable: {bad}")

    check()


smoke_connectivity()
