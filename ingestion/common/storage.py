import uuid
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq


def stringify_uuids(df):
    """Postgres returns UUID objects. Parquet readers expect the same IDs as strings."""
    df = df.copy()
    for col in df.select_dtypes(include=["object"]).columns:
        df[col] = df[col].map(lambda v: str(v) if isinstance(v, uuid.UUID) else v)
    return df


def build_key(
    source_system,
    source_object,
    logical_date,
    filename="part-000.parquet",
    layer="bronze",
):
    """A retry writes to the same key so dbt sees the batch once."""
    return (
        f"{layer}/{source_system}/{source_object}/"
        f"year={logical_date:%Y}/month={logical_date:%m}/day={logical_date:%d}/{filename}"
    )


def write_batches(batches, session, bucket, key):
    rows = 0
    with TemporaryDirectory() as workspace:
        files = []
        schemas = []
        for i, df in enumerate(batches):
            if df.empty:
                continue
            table = pa.Table.from_pandas(df, preserve_index=False)
            rows += len(df)
            path = Path(workspace) / f"{i}.parquet"
            pq.write_table(table, path)
            files.append(path)
            schemas.append(table.schema.remove_metadata())
        if not rows:
            raise ValueError(f"Refusing to replace {key} with an empty snapshot")

        # The first chunk can have nothing but nulls in a column like cancelled_at.
        schema = pa.unify_schemas(schemas, promote_options="permissive")
        output = files[0]
        if len(files) > 1:
            output = Path(workspace) / "batch.parquet"
            with pq.ParquetWriter(output, schema) as writer:
                for path in files:
                    writer.write_table(pq.ParquetFile(path).read().cast(schema))
        size = output.stat().st_size
        client = session.client("s3")
        if size < 8 * 1024 * 1024:
            client.put_object(Bucket=bucket, Key=key, Body=output.read_bytes())
        else:
            client.upload_file(str(output), bucket, key)
    return rows, size
