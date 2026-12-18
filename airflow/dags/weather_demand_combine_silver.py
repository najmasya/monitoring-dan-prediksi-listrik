"""Combine existing batch and stream weather-demand Silver, without changing either."""
from datetime import datetime, timezone

from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context


@dag(
    dag_id="weather_demand_combine_silver",
    schedule=None,
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    params={"month": Param(None, type=["null", "string"], description="UTC YYYY-MM; leave blank for all months")},
    tags=["medallion", "weather", "demand"],
)
def weather_demand_combine_silver():
    @task
    def combine_silver():
        from utils.weather_demand_combined import combine_weather_demand_silver

        return combine_weather_demand_silver(get_current_context()["params"]["month"])

    combine_silver()


weather_demand_combine_silver_dag = weather_demand_combine_silver()
