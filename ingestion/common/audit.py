from datetime import datetime, timezone


def add_audit_columns(df, source_system, source_object, logical_date, run_id, attempt_number=1):
  """Return a copy with source details, run metadata, and a UTC ingestion timestamp."""
  df = df.copy()
  df["ingested_at"] = datetime.now(timezone.utc)
  df["run_id"] = run_id
  df["source_system"] = source_system
  df["source_object"] = source_object
  df["logical_date"] = logical_date
  df["attempt_number"] = attempt_number

  return df