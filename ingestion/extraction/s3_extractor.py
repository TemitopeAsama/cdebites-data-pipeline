import os
from collections.abc import Iterator
from datetime import date
from tempfile import TemporaryFile

import pandas as pd
import pyarrow.parquet as pq
from dotenv import load_dotenv

from ingestion.common.settings import get_source_session


def list_partition_objects(s3, bucket: str, prefix: str) -> list[dict]:
    paginator = s3.get_paginator("list_objects_v2")

    objects = []

    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet"):
                objects.append(
                    {
                        "key": obj["Key"],
                        "size_bytes": obj["Size"],
                        "last_modified": obj["LastModified"],
                        "etag": obj["ETag"],
                    }
                )
    return sorted(objects, key=lambda o: o["key"])


def partition_batches(dataset: str, logical_date: date) -> Iterator[pd.DataFrame]:
    load_dotenv()
    bucket = os.environ["S3_SOURCE_BUCKET"]
    base = os.environ["S3_SOURCE_PREFIX"].strip("/")
    prefix = (
        f"{base}/{dataset}/".lstrip("/")
        + f"year={logical_date:%Y}/month={logical_date:%m}/day={logical_date:%d}/"
    )
    s3 = get_source_session().client("s3")
    objects = list_partition_objects(s3, bucket, prefix)
    if not objects:
        raise FileNotFoundError(f"No parquet files under s3://{bucket}/{prefix}")
    for obj in objects:
        with TemporaryFile() as file:
            s3.download_fileobj(bucket, obj["key"], file)
            file.seek(0)
            for batch in pq.ParquetFile(file).iter_batches(batch_size=25_000):
                df = batch.to_pandas()
                df["source_file"] = obj["key"]
                yield df


def extract_partition(dataset: str, logical_date: date) -> pd.DataFrame:
    return pd.concat(partition_batches(dataset, logical_date), ignore_index=True)
