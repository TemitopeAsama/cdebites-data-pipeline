from collections.abc import Iterator
from itertools import batched

import pandas as pd
import psycopg
from psycopg import sql

from ingestion.common.settings import get_database_settings


def table_batches(
    table_name: str, schema_name: str = "cde_capstone_project"
) -> Iterator[pd.DataFrame]:
    query = sql.SQL("select * from {}").format(sql.Identifier(schema_name, table_name))
    with psycopg.connect(**get_database_settings()) as conn:
        conn.read_only = True
        with conn.cursor(name="bronze_export") as cursor:
            cursor.execute(query)
            columns = [col.name for col in cursor.description]
            while rows := cursor.fetchmany(25_000):
                yield pd.DataFrame(rows, columns=columns)


def extract_table(
    table_name: str, schema_name: str = "cde_capstone_project"
) -> pd.DataFrame:
    return pd.concat(table_batches(table_name, schema_name), ignore_index=True)


def incremental_batches(table_name, day):
    """Reuse yesterday's rows only when their source ID and updated_at still match."""
    import os
    from datetime import timedelta
    from pathlib import Path
    from tempfile import TemporaryDirectory

    from botocore.exceptions import ClientError

    from ingestion.common.settings import get_target_session
    from ingestion.common.storage import build_key

    key_column = {"orders": "order_id", "payments": "payment_id"}[table_name]
    key = build_key("supabase", table_name, day - timedelta(days=1))
    with TemporaryDirectory() as tmp:
        previous = Path(tmp) / "previous.parquet"
        try:
            get_target_session().client("s3").download_file(
                os.environ["S3_RAW_BUCKET"], key, str(previous)
            )
        except ClientError as exc:
            if exc.response["Error"]["Code"] not in {"NoSuchKey", "404"}:
                raise
            yield from table_batches(table_name)
            return

        with psycopg.connect(**get_database_settings()) as conn:
            conn.read_only = True
            conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
            table = sql.Identifier("cde_capstone_project", table_name)
            pk = sql.Identifier(key_column)
            with conn.cursor(name="source_versions") as cursor:
                cursor.execute(
                    sql.SQL("select {}, updated_at from {}").format(pk, table)
                )

                def fetch(ids):
                    query = sql.SQL("select * from {} where {} = any(%s)").format(
                        table, pk
                    )
                    with conn.cursor() as rows:
                        rows.execute(query, (ids,))
                        return pd.DataFrame(
                            rows.fetchall(), columns=[c.name for c in rows.description]
                        )

                yield from merge_versions(previous, key_column, cursor, fetch)


def merge_versions(previous, key_column, versions, fetch):
    import pyarrow.parquet as pq

    # Starting from today's keys also drops rows that disappeared from Supabase.
    current = {}
    for key, stamp in versions:
        if key is None or str(key) in current:
            raise ValueError(f"Invalid {key_column} in source batch")
        current[str(key)] = (key, stamp)
    audit = [
        "source_system",
        "source_object",
        "logical_date",
        "run_id",
        "attempt_number",
        "ingested_at",
    ]
    for batch in pq.ParquetFile(previous).iter_batches(batch_size=25_000):
        frame = batch.to_pandas().drop(columns=audit)
        ids = frame[key_column].astype(str)
        stamps = ids.map(lambda key: current.get(key, (None, None))[1])
        keep = stamps.notna() & frame["updated_at"].eq(stamps)
        if keep.any():
            for key in ids[keep]:
                current.pop(key)
            yield frame.loc[keep]
    for keys in batched(current, 25_000):
        changed = fetch([current[key][0] for key in keys])
        if len(changed) != len(keys) or set(changed[key_column].astype(str)) != set(
            keys
        ):
            raise ValueError("Changed rows do not match the source keys")
        yield changed
