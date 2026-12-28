import io

import pandas as pd
import psycopg
import pyarrow.parquet as pq
from psycopg import sql

from ingestion.common.settings import get_database_settings


def run_query(query, params=None) -> pd.DataFrame:
  """Run a read-only query and return the output as a DataFrame"""
  settings = get_database_settings()

  with psycopg.connect(**settings) as conn:
      conn.read_only = True
      with conn.cursor() as cursor:
          cursor.execute(query, params)
          columns = [col.name for col in cursor.description]
          rows = cursor.fetchall()
      return pd.DataFrame(rows, columns=columns)


def extract_table(
    table_name: str,
    schema_name: str = "cde_capstone_project"
  ) -> pd.DataFrame:

  """Read all rows and columns from the specified Supabase table into a DataFrame."""
  query = sql.SQL(
    "SELECT * FROM {}"
  ).format(
    sql.Identifier(schema_name, table_name)
  )
  
  return run_query(query)


if __name__ == "__main__":
    df = extract_table("couriers")

    print("Shape:", df.shape)
    print("\nColumns:", df.columns.tolist())
    print("\nData types:")
    print(df.dtypes)

  # Psycopg serialization check
    print("\nCourier ID Python type:")
    if not df.empty:
        print(type(df["courier_id"].iloc[0]))

    buffer = io.BytesIO()

    df.to_parquet(
       buffer,
       engine="pyarrow",
       index=False
    )

    print("Parquet serialization successful")
    print("Parquet size:", buffer.getbuffer().nbytes, "bytes")

    buffer.seek(0)

    parquet_file = pq.ParquetFile(buffer)
    print("\nParquet schema:")
    print(parquet_file.schema)

    print("\nArrow schema:")
    print(parquet_file.schema_arrow)

    print("\nParquet row count:")
    print(parquet_file.metadata.num_rows)

    buffer.seek(0)

    restored_df = pd.read_parquet(buffer, engine="pyarrow")
    print("Row count preserved:", len(df) == len(restored_df))

    print(
        "UUID values preserved:",
        df["courier_id"].astype(str).equals(
            restored_df["courier_id"].astype(str)
        )
    )