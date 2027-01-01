from datetime import date, datetime, timezone

from airflow.sdk import Param, dag, get_current_context, task

from ingestion.sources import (
    FIRST_DAY,
    LAST_DAY,
    TELEMETRY,
    partition_dates,
    task_defaults,
)


@dag(
    dag_id="telemetry_backfill",
    start_date=datetime(2026, 12, 23, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    params={
        "start": Param(FIRST_DAY.isoformat(), type="string", format="date"),
        "end": Param(LAST_DAY.isoformat(), type="string", format="date"),
    },
    default_args=task_defaults(45),
    tags=["cdebites", "bronze", "telemetry"],
)
def s3_telemetry_ingestion():

    @task
    def dates():
        params = get_current_context()["params"]
        return partition_dates(
            date.fromisoformat(params["start"]), date.fromisoformat(params["end"])
        )

    @task
    def ingest_partition(dataset, day_iso):
        from ingestion.sources import load

        context = get_current_context()
        return load(
            "s3_telemetry",
            dataset,
            date.fromisoformat(day_iso),
            context["run_id"],
            context["ti"].try_number,
        )

    days = dates()
    for dataset in TELEMETRY:
        ingest_partition.override(task_id=dataset).partial(dataset=dataset).expand(
            day_iso=days
        )


s3_telemetry_ingestion()
