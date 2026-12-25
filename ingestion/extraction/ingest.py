import os

from dotenv import load_dotenv

from ingestion.common.audit import add_audit_columns
from ingestion.common.settings import get_target_session
from ingestion.common.storage import build_key, stringify_uuids, write_parquet_to_s3


def ingest(df, source_system, source_object, logical_date, run_id, attempt_number=1) -> dict:
    """Shared step for every source: add audit columns and write Parquet to the raw bucket."""
    load_dotenv()
    df = stringify_uuids(df)
    df = add_audit_columns(
        df, source_system, source_object, logical_date, run_id, attempt_number
    )
    key = build_key(source_system, source_object, logical_date)
    write_parquet_to_s3(df, get_target_session(), os.environ["S3_RAW_BUCKET"], key)
    return {"key": key, "rows": len(df)}