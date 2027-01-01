from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.trigger_dagrun import (
    TriggerDagRunOperator,
)
from airflow.sdk import dag


@dag(
    dag_id="pipeline_orchestrator",
    start_date=datetime(2026, 12, 23, tzinfo=timezone.utc),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=6),
    tags=["cdebites", "orchestration"],
)
def pipeline_orchestrator():

    ingestion = TriggerDagRunOperator(
        task_id="trigger_ingestion",
        trigger_dag_id="bronze_ingestion",
        wait_for_completion=True,
        poke_interval=30,
        deferrable=True,
    )

    transformation = TriggerDagRunOperator(
        task_id="trigger_transformation",
        trigger_dag_id="dbt_transformation",
        wait_for_completion=True,
        poke_interval=30,
        deferrable=True,
    )

    ingestion >> transformation


pipeline_orchestrator()
