from datetime import datetime, timezone
from pathlib import Path

from airflow.sdk import dag, task

from ingestion.sources import task_defaults


@dag(
    dag_id="dbt_transformation",
    start_date=datetime(2026, 12, 23, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=task_defaults(65),
    tags=["cdebites", "transformation"],
)
def dbt_transformation():

    @task
    def transform_and_test():
        from cdebites_data_pipeline import publish

        root = Path(__file__).resolve().parents[2]
        publish(root / "dbt", root / "published")

    transform_and_test()


dbt_transformation()
