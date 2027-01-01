import argparse
import logging
from datetime import date, datetime, timezone

from ingestion.sources import (
    FIRST_DAY,
    LAST_DAY,
    SHEETS,
    SUPABASE_TABLES,
    TELEMETRY,
    load,
    partition_dates,
)


def tasks(today, dates):
    for system, names in (("supabase", SUPABASE_TABLES), ("google_sheets", SHEETS)):
        for name in names:
            yield system, name, today
    for name in TELEMETRY:
        for day in dates:
            yield "s3_telemetry", name, date.fromisoformat(day)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--start", type=date.fromisoformat, default=FIRST_DAY)
    parser.add_argument("--end", type=date.fromisoformat, default=LAST_DAY)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    now = datetime.now(timezone.utc)
    run_id = f"manual-{now:%Y%m%dT%H%M%S%f}"
    failures = 0
    for system, name, day in tasks(now.date(), partition_dates(args.start, args.end)):
        try:
            result = load(system, name, day, run_id)
            logging.info(
                "%s wrote %s rows to %s", run_id, result["rows"], result["key"]
            )
        except Exception:
            logging.exception("Failed to load %s.%s for %s", system, name, day)
            failures += 1
    return int(bool(failures))


if __name__ == "__main__":
    raise SystemExit(main())
