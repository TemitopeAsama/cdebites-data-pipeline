import os
from datetime import date, timedelta

SUPABASE_TABLES = (
    "couriers",
    "restaurants",
    "users",
    "orders",
    "order_items",
    "payments",
)
SHEETS = {
    "support_refunds_disputes": "GSHEET_SUPPORT_REFUNDS_DISPUTES_ID",
    "restaurant_commission_contracts": "GSHEET_RESTAURANT_COMMISSION_CONTRACTS_ID",
    "marketing_campaign_promos": "GSHEET_MARKETING_CAMPAIGN_PROMOS_ID",
    "courier_shifts_incentives": "GSHEET_COURIER_SHIFTS_INCENTIVES_ID",
}
TELEMETRY = ("app_events", "driver_gps_pings")
FIRST_DAY = date(2026, 10, 1)
LAST_DAY = date(2026, 10, 31)


def partition_dates(start: date, end: date) -> list[str]:
    if not 0 <= (end - start).days < 366:
        raise ValueError("Choose a range of 1 to 366 days")
    return [
        (start + timedelta(days=i)).isoformat() for i in range((end - start).days + 1)
    ]


def load(system, name, day, run_id, attempt=1):
    from ingestion.extraction.ingest import ingest

    if system == "supabase":
        from ingestion.extraction.supabase_extractor import (
            incremental_batches,
            table_batches,
        )

        if os.getenv("CDE_INCREMENTAL") == "true" and name in {"orders", "payments"}:
            data = incremental_batches(name, day)
        else:
            data = table_batches(name)
    elif system == "google_sheets":
        from ingestion.extraction.gsheets_extractor import extract_sheet

        data = extract_sheet(name)
    elif system == "s3_telemetry":
        from ingestion.extraction.s3_extractor import partition_batches

        data = partition_batches(name, day)
    else:
        raise ValueError(f"Unknown source: {system}")
    return ingest(data, system, name, day, run_id, attempt)


def task_defaults(timeout_minutes):
    email = os.getenv("CDE_ALERT_EMAIL")
    return {
        "execution_timeout": timedelta(minutes=timeout_minutes),
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "email_on_failure": bool(email),
        "email_on_retry": False,
        "email": email,
    }
