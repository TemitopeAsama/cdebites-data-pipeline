import logging
import sys
from datetime import date, datetime, timedelta, timezone

from extraction.gsheets_extractor import (
    SHEET_ENV_VARS,
    extract_sheet,
)
from extraction.ingest import ingest
from extraction.s3_extractor import extract_partition
from extraction.supabase_extractor import extract_table

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)

log = logging.getLogger(__name__)

RUN_ID = "manual-" + datetime.now(timezone.utc).strftime(
    "%Y%m%dT%H%M%S"
)

TODAY = date.today()

SUPABASE_TABLES = [
    "couriers",
    "restaurants",
    "users",
    "orders",
    "order_items",
    "payments",
]

S3_DATASETS = [
    "app_events",
    "driver_gps_pings",
]

S3_START = date(2026, 10, 1)
S3_END = date(2026, 10, 31)


def tasks():
    for table in SUPABASE_TABLES:
        yield f"supabase.{table}", lambda t=table: ingest(
            extract_table(t),
            "supabase",
            t,
            TODAY,
            RUN_ID,
        )

    for name in SHEET_ENV_VARS:
        yield f"sheets.{name}", lambda n=name: ingest(
            extract_sheet(n),
            "google_sheets",
            n,
            TODAY,
            RUN_ID,
        )

    for dataset in S3_DATASETS:
        day = S3_START

        while day <= S3_END:
            yield f"s3.{dataset}.{day}", lambda ds=dataset, d=day: ingest(
                extract_partition(ds, d),
                "s3_telemetry",
                ds,
                d,
                RUN_ID,
            )

            day += timedelta(days=1)


def main() -> int:
    failures = []

    for name, task in tasks():
        try:
            result = task()

            log.info(
                "OK %s -> %s (%s rows)",
                name,
                result["key"],
                result["rows"],
            )

        except Exception:
            log.exception("FAIL %s", name)
            failures.append(name)

    log.info(
        "Run %s finished: %d failed",
        RUN_ID,
        len(failures),
    )

    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())