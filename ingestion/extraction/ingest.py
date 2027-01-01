import json
import os
from time import monotonic

import pandas as pd
from dotenv import load_dotenv

from ingestion.common.audit import add_audit_columns
from ingestion.common.settings import get_target_session
from ingestion.common.storage import build_key, stringify_uuids, write_batches


def ingest(
    df, source_system, source_object, logical_date, run_id, attempt_number=1
) -> dict:
    load_dotenv()
    started = monotonic()
    frames = [df] if isinstance(df, pd.DataFrame) else df
    batches = (
        add_audit_columns(
            stringify_uuids(frame),
            source_system,
            source_object,
            logical_date,
            run_id,
            attempt_number,
        )
        for frame in frames
    )
    key = build_key(source_system, source_object, logical_date)
    bucket = os.environ["S3_RAW_BUCKET"]
    session = get_target_session()
    rows, size = write_batches(batches, session, bucket, key)
    manifest = dict(
        key=key,
        rows=rows,
        size_bytes=size,
        run_id=run_id,
        attempt_number=attempt_number,
        elapsed_seconds=round(monotonic() - started, 3),
    )
    session.client("s3").put_object(
        Bucket=bucket,
        Key=f"manifests/{key}.json",
        Body=json.dumps(manifest).encode(),
        ContentType="application/json",
    )
    return {"key": key, "rows": rows}
