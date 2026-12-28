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
        upload = session.client.return_value.put_object.call_args.kwargs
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
    assert clean_headers([" id ", "", "id"]) == ["id", "unnamed_2", "id_2"]
