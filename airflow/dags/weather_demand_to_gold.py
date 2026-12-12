"""Build Gold batch features for retrospective weather-demand analysis."""
from datetime import datetime, timezone

from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context


@dag(
    dag_id="weather_demand_to_gold",
    schedule=None,
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    params={"month": Param(None, type=["null", "string"], description="UTC YYYY-MM; null refreshes all Silver months")},
    tags=["medallion", "weather", "demand"],
)
def weather_demand_to_gold():
    @task(retries=2)
    def silver_to_gold():
        from utils.weather_demand_gold import transform_weather_demand_to_gold

        return transform_weather_demand_to_gold(get_current_context()["params"]["month"])

    silver_to_gold()


weather_demand_to_gold_dag = weather_demand_to_gold()
