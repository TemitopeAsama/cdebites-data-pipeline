import io
import uuid

def stringify_uuids(df):
  df = df.copy()
  for col in df.select_dtypes(include=["object"]).columns:
    df[col]= df[col].map(lambda v: str(v) if isinstance(v, uuid.UUID) else v)
  return df

def build_key(source_system, source_object, logical_date, filename="part-000.parquet"):
  return (
    f"{source_system}/{source_object}/"
    f"year={logical_date:%Y}/month={logical_date:%m}/day={logical_date:%d}/{filename}"
  )

def write_parquet_to_s3(df, session, bucket, key):
  buffer = io.BytesIO()
  df.to_parquet(buffer, engine="pyarrow", index=False)
  session.client('s3').put_object(Bucket=bucket, Key=key, Body=buffer.getvalue())
  return key