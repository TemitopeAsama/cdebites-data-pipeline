import os
from datetime import datetime, timedelta, timezone

from airflow.sdk import dag, get_current_context, task, task_group

from ingestion.sources import SHEETS, SUPABASE_TABLES, TELEMETRY, task_defaults


@dag(
    dag_id="bronze_ingestion",
    start_date=datetime(2026, 12, 23, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=3,
    default_args=task_defaults(45),
    tags=["cdebites", "bronze"],
)
def bronze_ingestion():

    @task
    def ingest_source(source_system, source_object):
        from ingestion.sources import load

        context = get_current_context()
        day = context["dag_run"].run_after.date()
        if source_system == "s3_telemetry":
            # Today's GPS partition is still being written at 02:00 UTC.
            day -= timedelta(days=1)
        return load(
            source_system,
            source_object,
            day,
            context["run_id"],
            context["ti"].try_number,
        )

    @task_group
    def source_group(system, names):
        for name in names:
            ingest_source.override(task_id=name)(system, name)

    source_group.override(group_id="supabase")("supabase", SUPABASE_TABLES)
    source_group.override(group_id="google_sheets")("google_sheets", SHEETS)
    if os.getenv("CDE_DAILY_TELEMETRY") == "true":
        source_group.override(group_id="telemetry")("s3_telemetry", TELEMETRY)


bronze_ingestion()
