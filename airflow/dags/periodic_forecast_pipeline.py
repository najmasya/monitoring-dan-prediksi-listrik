"""Generate periodic forecasts and atomically publish them to Postgres."""
from __future__ import annotations

from datetime import datetime, timedelta
import os
from zoneinfo import ZoneInfo

import requests
from airflow.decorators import dag, task
from airflow.models import Variable

from utils.alert import on_failure_callback
from utils.postgres_writer import publish_periodic_forecasts_to_postgres


WIB = ZoneInfo("Asia/Jakarta")
TRAINER_URL = os.getenv("TRAINER_URL", "http://trainer:8082").rstrip("/")
REQUEST_TIMEOUT = (10, 15 * 60)

DEFAULT_ARGS = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=20),
    "execution_timeout": timedelta(minutes=20),
    "on_failure_callback": on_failure_callback,
}


def _call_forecast(endpoint: str) -> dict:
    """Call a protected trainer endpoint without exposing its token to task logs."""
    token = os.getenv("JOB_RUNNER_TOKEN") or Variable.get("JOB_RUNNER_TOKEN")
    response = requests.post(
        f"{TRAINER_URL}/{endpoint}",
        headers={"X-Token": token},
        timeout=REQUEST_TIMEOUT,
    )
    response.raise_for_status()
    result = response.json()
    if result.get("status") != "success" or int(result.get("count", 0)) <= 0:
        raise RuntimeError(f"Trainer {endpoint} did not produce a forecast artifact")

    # Do not put the potentially large prediction payload in XCom.
    return {
        "status": result["status"],
        "count": int(result["count"]),
        "target_date": result.get("target_date"),
    }


def _is_monday_boundary(data_interval_end) -> bool:
    """Select the weekly branch for the run just after Monday starts in WIB."""
    return data_interval_end.astimezone(WIB).weekday() == 0


@dag(
    dag_id="periodic_forecast_pipeline",
    default_args=DEFAULT_ARGS,
    description="Generate daily forecasts and atomically publish daily/weekly forecasts on Monday",
    schedule="30 0 * * *",
    start_date=datetime(2025, 1, 1, tzinfo=WIB),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
    tags=["forecast", "periodic", "serving"],
)
def periodic_forecast_pipeline():
    @task(task_id="generate_daily_forecast")
    def generate_daily_forecast():
        return _call_forecast("daily-forecast")

    @task.short_circuit(task_id="weekly_boundary", ignore_downstream_trigger_rules=False)
    def weekly_boundary(**context):
        return _is_monday_boundary(context["data_interval_end"])

    @task(task_id="generate_weekly_forecast")
    def generate_weekly_forecast():
        return _call_forecast("weekly-forecast")

    @task(task_id="publish_periodic_forecasts", trigger_rule="none_failed_min_one_success")
    def publish_periodic_forecasts():
        return publish_periodic_forecasts_to_postgres()

    daily = generate_daily_forecast()
    boundary = weekly_boundary()
    weekly = generate_weekly_forecast()
    publish = publish_periodic_forecasts()

    daily >> boundary
    daily >> publish
    boundary >> weekly >> publish


periodic_forecast_pipeline_dag = periodic_forecast_pipeline()
