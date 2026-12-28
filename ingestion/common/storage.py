import io
import uuid


def stringify_uuids(df):
    """Return a copy with UUID values in object columns converted to strings."""
    df = df.copy()
    for col in df.select_dtypes(include=["object"]).columns:
        df[col] = df[col].map(lambda v: str(v) if isinstance(v, uuid.UUID) else v)
    return df


def build_key(
    source_system, source_object, logical_date, filename="part-000.parquet", layer="bronze"
):
    """Build an S3 key partitioned by source, year, month, and day using the logical date."""
    return (
        f"{layer}/{source_system}/{source_object}/"
        f"year={logical_date:%Y}/month={logical_date:%m}/day={logical_date:%d}/{filename}"
    )


def write_parquet_to_s3(df, session, bucket, key):
    """Upload the DataFrame to S3 as Parquet without its index and return the object key."""
    buffer = io.BytesIO()
    df.to_parquet(buffer, engine="pyarrow", index=False)
    session.client("s3").put_object(Bucket=bucket, Key=key, Body=buffer.getvalue())
    return key
