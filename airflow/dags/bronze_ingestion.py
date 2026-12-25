from datetime import date, datetime, timedelta, timezone

from airflow.sdk import dag, task, task_group, get_current_context


@dag(
  dag_id="bronze_ingestion",
  start_date=datetime(2026, 12, 23, tzinfo=timezone.utc),
  schedule=None,
  catchup=False,
  max_active_runs=1,
  max_active_tasks=1,
  default_args={
    "retries": 2,
    "retry_delay": timedelta(minutes=2)
  },
  tags=["cdebites", "bronze"]
)

def bronze_ingestion():

  @task
  def ingest_source(
    source_system,
    source_object,
    source_partition_date=None,
  ):
    from ingestion.extraction.ingest import ingest
    from ingestion.extraction.supabase_extractor import extract_table
    from ingestion.extraction.gsheets_extractor import extract_sheet
    from ingestion.extraction.s3_extractor import extract_partition

    context = get_current_context()

    logical_date = (
      date.fromisoformat(source_partition_date)
      if source_partition_date
      else context["dag_run"].run_after.date()
    )

    if source_system == "supabase":
      df = extract_table(source_object)
    elif source_system == "google_sheets":
      df = extract_sheet(source_object)
    elif source_system == "s3_telemetry":
      df = extract_partition(source_object, logical_date)
    else:
        raise ValueError(f"Unknown source: {source_system}")

    return ingest(
      df,
      source_system,
      source_object,
      logical_date,
      context["run_id"],
      context["ti"].try_number,
    )

  
  @task_group(group_id="supabase")
  def supabase_tasks():
      for table in [
          "couriers",
          "restaurants",
          "users",
          "orders",
          "order_items",
          "payments",
      ]:
          ingest_source.override(
              task_id=table
          )("supabase", table)

  @task_group(group_id="google_sheets")
  def gsheets_tasks():
      for sheet in [
          "support_refunds_disputes",
          "restaurant_commission_contracts",
          "marketing_campaign_promos",
          "courier_shifts_incentives",
      ]:
          ingest_source.override(
              task_id=sheet
          )("google_sheets", sheet)

  @task_group(group_id="s3_telemetry")
  def s3_tasks():
      for dataset in ["app_events", "driver_gps_pings"]:
          day = date(2026, 10, 1)

          while day <= date(2026, 10, 31):
              ingest_source.override(
                  task_id=f"{dataset}_{day:%Y%m%d}"
              )(
                  "s3_telemetry",
                  dataset,
                  day.isoformat(),
              )

              day += timedelta(days=1)

  supabase_tasks()
  gsheets_tasks()
  s3_tasks()


bronze_ingestion()