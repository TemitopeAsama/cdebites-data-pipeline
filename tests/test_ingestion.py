from datetime import date
from io import BytesIO
from unittest.mock import Mock
from uuid import UUID

import pandas as pd
import pytest

from ingestion.extraction import ingest, s3_extractor
from ingestion.extraction.gsheets_extractor import clean_headers


def test_bronze_retry_preserves_key_and_records_attempt(monkeypatch):
    session = Mock()
    monkeypatch.setattr(ingest, "get_target_session", lambda: session)
    monkeypatch.setattr(ingest, "load_dotenv", lambda: None)
    monkeypatch.setenv("S3_RAW_BUCKET", "test-bucket")
    source = pd.DataFrame({"order_id": [UUID(int=1)]})
    for attempt in [1, 2]:
        result = ingest.ingest(
            source, "supabase", "orders", date(2026, 1, 2), "run", attempt
        )
        assert result == {
            "key": "bronze/supabase/orders/year=2026/month=01/day=02/part-000.parquet",
            "rows": 1,
        }
        upload = session.client.return_value.put_object.call_args_list[-2].kwargs
        assert upload["Bucket"] == "test-bucket"
        assert upload["Key"] == result["key"]
        row = pd.read_parquet(BytesIO(upload["Body"])).iloc[0]
        assert row.order_id == str(UUID(int=1))
        assert row.attempt_number == attempt
        assert row.run_id == "run"
        assert row.logical_date == date(2026, 1, 2)
        assert row.ingested_at.tzinfo is not None
    assert list(source.columns) == ["order_id"]


def test_missing_partition_fails_before_download(monkeypatch):
    session = Mock()
    s3 = session.client.return_value
    s3.get_paginator.return_value.paginate.return_value = [
        {},
        {"Contents": [{"Key": "_SUCCESS"}]},
    ]
    monkeypatch.setattr(s3_extractor, "get_source_session", lambda: session)
    monkeypatch.setattr(s3_extractor, "load_dotenv", lambda: None)
    monkeypatch.setenv("S3_SOURCE_BUCKET", "test-bucket")
    monkeypatch.setenv("S3_SOURCE_PREFIX", "events")
    with pytest.raises(FileNotFoundError, match="app_events/year=2026/month=10/day=01"):
        s3_extractor.extract_partition("app_events", date(2026, 10, 1))
    s3.get_object.assert_not_called()


def test_sheets_headers():
    assert clean_headers(["id", "id", "id_2"]) == ["id", "id_2", "id_2_2"]
    assert clean_headers([" id ", "", "id"]) == ["id", "unnamed_2", "id_2"]


def test_multiple_chunks_preserve_nulls_and_rows():
    from ingestion.common.storage import write_batches

    session = Mock()
    frames = [
        pd.DataFrame({"id": [1], "note": [None]}),
        pd.DataFrame({"id": [2], "note": ["late"]}),
    ]
    rows, size = write_batches(iter(frames), session, "bucket", "key")
    data = session.client.return_value.put_object.call_args.kwargs["Body"]
    result = pd.read_parquet(BytesIO(data))
    assert rows == 2 and size == len(data)
    assert result.id.tolist() == [1, 2] and result.note.isna().tolist() == [True, False]
    with pytest.raises(ValueError, match="empty snapshot"):
        write_batches([], session, "bucket", "key")
    assert session.client.return_value.put_object.call_count == 1


def test_backfill_boundaries():
    from ingestion.sources import FIRST_DAY, LAST_DAY, partition_dates

    assert len(partition_dates(FIRST_DAY, LAST_DAY)) == 31
    assert partition_dates(LAST_DAY, LAST_DAY) == ["2026-10-31"]
    with pytest.raises(ValueError):
        partition_dates(LAST_DAY, FIRST_DAY)


def test_incremental_refresh_includes_late_changes_and_drops_deleted_keys(tmp_path):
    from ingestion.common.audit import add_audit_columns
    from ingestion.extraction.supabase_extractor import merge_versions

    old, new = pd.Timestamp("2026-01-01"), pd.Timestamp("2026-02-01")
    previous = tmp_path / "orders.parquet"
    rows = pd.DataFrame(
        {"order_id": ["kept", "changed", "deleted"], "updated_at": [old, new, old]}
    )
    add_audit_columns(rows, "supabase", "orders", old.date(), "old").to_parquet(
        previous, index=False
    )
    fetch = Mock(
        return_value=pd.DataFrame(
            {"order_id": ["changed", "new"], "updated_at": [old, new]}
        )
    )
    versions = [("kept", old), ("changed", old), ("new", new)]
    result = pd.concat(merge_versions(previous, "order_id", versions, fetch))
    fetch.assert_called_once_with(["changed", "new"])
    assert result.order_id.tolist() == ["kept", "changed", "new"]
    assert "run_id" not in result.columns
