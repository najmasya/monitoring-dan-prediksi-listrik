"""Manually refresh one UTC weather/demand Silver partition from Bronze."""
from datetime import datetime, timezone

from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context


@dag(
    dag_id="weather_demand_to_silver",
    schedule=None,
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    params={
        "mode": Param(type="string", enum=["batch", "stream"]),
        "date": Param(None, type=["null", "string"], description="UTC YYYY-MM-DD; batch also accepts YYYY-MM"),
        "month": Param(None, type=["null", "string"], description="Batch-only UTC YYYY-MM, instead of date"),
    },
    tags=["medallion", "weather", "demand"],
)
def weather_demand_to_silver():
    @task(retries=2)
    def bronze_to_silver():
        from utils.weather_demand_silver import transform_weather_demand_to_silver

        params = get_current_context()["params"]
        return transform_weather_demand_to_silver(params["mode"], date=params["date"], month=params["month"])

    bronze_to_silver()


weather_demand_to_silver_dag = weather_demand_to_silver()
