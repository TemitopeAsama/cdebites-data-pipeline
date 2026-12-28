import io
import os
from datetime import date

import pandas as pd
from dotenv import load_dotenv

from ingestion.common.settings import get_source_session


def list_partition_objects(s3, bucket:str, prefix: str ) -> list[str]:
  """Returns bucket objects, sizes in bytes, etag, and modification times under the S3 prefix."""
  paginator = s3.get_paginator('list_objects_v2')

  objects = []

  for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
    for obj in page.get('Contents', []):
      if obj['Key'].endswith('.parquet'):
        objects.append(
          {
            "key": obj["Key"],
            "size_bytes": obj["Size"],
            "last_modified": obj["LastModified"],
            "etag": obj["ETag"]
          }
        )
  return sorted(objects, key=lambda o: o["key"])

def extract_partition(dataset: str, logical_date: date) -> pd.DataFrame:
  load_dotenv()
  bucket = os.environ["S3_SOURCE_BUCKET"]
  base = os.environ["S3_SOURCE_PREFIX"].strip("/")
  prefix = (
    f"{base}/{dataset}/"
    f"year={logical_date:%Y}/month={logical_date:%m}/day={logical_date:%d}/"
  )
  s3 = get_source_session().client("s3")
  objects = list_partition_objects(s3, bucket, prefix)
  if not objects:
    raise FileNotFoundError(f"No parquet files under s3://{bucket}/{prefix}")
  frames = []
  for obj in objects:
    body = s3.get_object(Bucket=bucket, Key=obj["key"])["Body"].read()
    df = pd.read_parquet(io.BytesIO(body), engine="pyarrow")
    df["source_file"] = obj["key"]
    frames.append(df)
  return pd.concat(frames, ignore_index=True)