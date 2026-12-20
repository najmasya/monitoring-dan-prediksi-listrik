"""Weekly scheduled retraining pipeline for hourly, daily, and weekly models."""
from __future__ import annotations

from datetime import datetime, timedelta
import os
from zoneinfo import ZoneInfo

import requests
from airflow.decorators import dag, task
from airflow.models import Variable

from utils.alert import on_failure_callback


WIB = ZoneInfo("Asia/Jakarta")
TRAINER_URL = os.getenv("TRAINER_URL", "http://trainer:8082").rstrip("/")
REQUEST_TIMEOUT = (10, 30 * 60)

DEFAULT_ARGS = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": on_failure_callback,
}


def _call_train(endpoint: str) -> dict:
    """Call a protected trainer endpoint without exposing its token to task logs."""
    token = os.getenv("JOB_RUNNER_TOKEN") or Variable.get("JOB_RUNNER_TOKEN")
    response = requests.post(
        f"{TRAINER_URL}/{endpoint}",
        headers={"X-Token": token},
        timeout=REQUEST_TIMEOUT,
    )
    response.raise_for_status()
    result = response.json()
    if result.get("status") != "success":
        raise RuntimeError(f"Trainer {endpoint} failed: {result}")
    return {
        "endpoint": endpoint,
        "status": result.get("status"),
        "horizon": result.get("horizon"),
        "run_id": result.get("run_id"),
        "promoted_to_champion": result.get("promoted_to_champion"),
    }


@dag(
    dag_id="weekly_retrain_pipeline",
    default_args=DEFAULT_ARGS,
    description="Weekly scheduled retraining for hourly, daily, and weekly weather-aware models",
    schedule="0 1 * * 0",
    start_date=datetime(2025, 1, 1, tzinfo=WIB),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=90),
    tags=["ml", "retrain", "weekly"],
)
def weekly_retrain_pipeline():
    @task(task_id="retrain_hourly")
    def retrain_hourly():
        return _call_train("train")

    @task(task_id="retrain_daily")
    def retrain_daily():
        return _call_train("daily-train")

    @task(task_id="retrain_weekly")
    def retrain_weekly():
        return _call_train("weekly-train")

    retrain_hourly() >> retrain_daily() >> retrain_weekly()


weekly_retrain_pipeline_dag = weekly_retrain_pipeline()
