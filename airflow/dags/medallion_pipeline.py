"""Medallion Pipeline DAG (Node B):
Bronze -> Silver (Cleanse & Quarantine) -> Gold (Marts & Features) -> Data Quality Gate -> Postgres Serving.
"""
from datetime import datetime, timedelta
import os
from airflow.decorators import dag, task
from utils.alert import on_failure_callback
from utils.bronze import check_bronze_landing
from utils.silver import transform_bronze_to_silver
from utils.gold import transform_silver_to_gold
from utils.quality import evaluate_data_quality
from utils.postgres_writer import publish_gold_to_postgres


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "on_failure_callback": on_failure_callback,
}


@dag(
    dag_id="medallion_pipeline",
    default_args=default_args,
    description="Orchestrates Bronze -> Silver -> Gold and enforces Quality Gate before Postgres publishing",
    schedule_interval=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["medallion", "lakehouse", "dq"],
)
def medallion_pipeline():

    @task(task_id="check_bronze")
    def task_check_bronze():
        return check_bronze_landing(min_files=1)

    @task(task_id="bronze_to_silver")
    def task_bronze_to_silver(**context):
        exec_date = str(context.get("logical_date") or context.get("execution_date"))
        return transform_bronze_to_silver(execution_date=exec_date)

    @task(task_id="silver_to_gold")
    def task_silver_to_gold():
        return transform_silver_to_gold()

    @task(task_id="data_quality_gate")
    def task_quality_gate(**context):
        run_id = str(context.get("run_id", "manual_run"))
        return evaluate_data_quality(run_id=run_id)

    @task(task_id="publish_to_postgres")
    def task_publish_postgres(**context):
        if os.getenv("PUBLISH_POSTGRES", "true").lower() == "false":
            return {"status": "skipped", "reason": "PUBLISH_POSTGRES=false"}
        dag_id = str(context["dag"].dag_id)
        run_id = str(context.get("run_id", "manual_run"))
        return publish_gold_to_postgres(dag_id=dag_id, run_id=run_id)

    bronze_res = task_check_bronze()
    silver_res = task_bronze_to_silver()
    gold_res = task_silver_to_gold()
    dq_res = task_quality_gate()
    pub_res = task_publish_postgres()

    bronze_res >> silver_res >> gold_res >> dq_res >> pub_res


medallion_pipeline()
