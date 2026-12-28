from datetime import date, datetime, timedelta, timezone

from airflow.sdk import dag, get_current_context, task, task_group


@dag(
    dag_id="telemetry_backfill",
    start_date=datetime(2026, 12, 23, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["cdebites", "bronze", "telemetry"],
)
def s3_telemetry_ingestion():

    @task
    def ingest_partition(dataset, partition_date):
        from ingestion.extraction.ingest import ingest
        from ingestion.extraction.s3_extractor import extract_partition

        context = get_current_context()
        logical_date = date.fromisoformat(partition_date)

        df = extract_partition(dataset, logical_date)

        return ingest(
            df,
            "s3_telemetry",
            dataset,
            logical_date,
            context["run_id"],
            context["ti"].try_number,
        )

    @task_group
    def ingest_dataset(dataset):
        day = date(2026, 10, 1)

        while day <= date(2026, 10, 31):
            ingest_partition.override(
                task_id=f"partition_{day:%Y%m%d}"
            )(dataset, day.isoformat())

            day += timedelta(days=1)

    ingest_dataset.override(group_id="app_events")("app_events")
    ingest_dataset.override(group_id="driver_gps_pings")("driver_gps_pings")


s3_telemetry_ingestion()