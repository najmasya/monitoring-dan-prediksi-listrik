"""Process landed stream JSON into Silver and Gold without running ingestion again."""
from datetime import datetime, timezone

from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context


@dag(
    dag_id="stream_to_silver",
    schedule=None,
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    params={"date": Param(type="string", format="date", description="UTC event date")},
    tags=["medallion", "stream", "silo"],
    description="Transform stream partitions from Bronze through Silver to Gold",
)
def stream_to_silver():
    @task(retries=2)
    def bronze_stream_to_silver():
        from utils.stream_silver import transform_stream_to_silver

        return transform_stream_to_silver(get_current_context()["params"]["date"])

    @task(retries=2)
    def silver_stream_to_gold(silver_result):
        from utils.stream_gold import transform_stream_to_gold

        return transform_stream_to_gold(silver_result)

    silver_stream_to_gold(bronze_stream_to_silver())


stream_to_silver()
