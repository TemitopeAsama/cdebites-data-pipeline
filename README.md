# CDEBites data pipeline

CDEBites brings food delivery orders, payments, app activity, courier locations and operational spreadsheets into a daily analytics pipeline. The data comes from three systems with different clocks. An order can change after checkout, a GPS file can arrive late, and a refund can appear in a spreadsheet days after delivery.

Consider a restaurant with rising order volume and falling payouts. An analyst needs to connect order totals to payments, refunds and the restaurant’s commission terms. The key modeling decision is to preserve the grain of each dataset. Joining three order items directly to two payment attempts produces six rows and can inflate both sales and collections.

## Daily workflow

The diagram describes the complete workflow. The [local setup](#local-setup) covers the Python components you can run independently while the Airflow DAGs, dbt models and Docker integration are being completed.

```mermaid
flowchart LR
    DB[Supabase] --> PY[Python extraction]
    S3[S3 telemetry] --> PY
    GS[Google Sheets] --> PY
    PY --> B[(S3 bronze Parquet)]
    B --> ST[dbt staging]
    ST --> INT[Intermediate models]
    INT --> M[Analytics marts]
    AF[Airflow in Docker Compose] -. schedules .-> PY
    AF -. runs dbt build .-> ST
```

**Airflow** schedules the daily batch and passes the logical date, run ID and attempt number to the extraction tasks. Independent tasks let an operator retry a failed source without fetching successful sources again. The transformation step waits for the inputs it needs.

**Docker Compose** runs the Airflow scheduler, DAG processor, API server, worker and triggerer alongside PostgreSQL and Redis. PostgreSQL stores Airflow metadata. Supabase holds the application data. The local Airflow UI uses [port 8080](http://localhost:8080).

**dbt** standardizes source types and identifiers in staging, then combines records at a consistent level of detail. For the restaurant example, intermediate models aggregate items and payment attempts separately before joining them to orders. The reporting model can then summarize daily activity by restaurant without counting an order multiple times.

### What to check before using the results

- **Completeness.** Compare each extraction’s row count and destination key with the expected inputs for the logical date. Investigate a missing telemetry partition separately from a file containing zero events.
- **Uniqueness.** Test that the order-level model has exactly one row per order ID. Check that every order item references an existing order.
- **Reconciliation.** Compare payment totals by day before and after joining to orders, using the same payment status filters and date convention. Investigate any change before publishing the figures.

## Source inventory

| Source | What the pipeline reads | How it selects data |
| --- | --- | --- |
| Supabase PostgreSQL | `couriers`, `restaurants`, `users`, `orders`, `order_items`, `payments` | The Python extractor reads a full table from the `cde_capstone_project` schema using a read-only connection. |
| Amazon S3 | `app_events`, `driver_gps_pings` | Each task selects a single day of Parquet files and records the original object key in `source_file`. |
| Google Sheets | Support refunds and disputes, restaurant commission contracts, marketing campaigns and promotions, courier shifts and incentives | Each run takes a full snapshot of the first worksheet unless a tab title is supplied. |

The [source profiling notebooks](notebooks/) document the initial exploration of each system. The [decision log](docs/decisions.md) explains why the project uses Python for extraction and how it handles changes over time.

## Local setup

From the repository root, use uv to install the dependencies pinned in [uv.lock](uv.lock). The project targets Python 3.14.

```bash
uv sync --locked
```

### Check the pipeline without credentials

This example creates a single order in memory, adds audit metadata and prints its destination key. It makes no cloud requests and writes no data.

```bash
PYTHONPATH=ingestion .venv/bin/python - <<'PY'
from datetime import date
import pandas as pd
from ingestion.common.audit import add_audit_columns
from ingestion.common.storage import build_key

day = date(2026, 10, 1)
orders = pd.DataFrame({"order_id": [1]})
batch = add_audit_columns(orders, "supabase", "orders", day, "local-check")
assert batch.loc[0, "logical_date"] == day
print(build_key("supabase", "orders", day))
PY
```

Expected output

```text
bronze/supabase/orders/year=2026/month=10/day=01/part-000.parquet
```

### Connect the sources

Keep credentials in a local `.env` file. This command preserves an existing configuration.

```bash
cp -n .env.example .env
```

| Connection | Environment variables |
| --- | --- |
| Supabase | `SB_DATABASE_HOST`, `SB_DATABASE_PORT`, `SB_DATABASE_NAME`, `SB_DATABASE_USERNAME`, `SB_DATABASE_PASSWORD` |
| AWS profiles | `AWS_REGION`, `SOURCE_AWS_PROFILE` for reading telemetry, `AWS_PROFILE` for writing to the destination |
| S3 locations | `S3_SOURCE_BUCKET`, `S3_SOURCE_PREFIX`, `S3_RAW_BUCKET` |
| Google service account | `GOOGLE_SERVICE_ACCOUNT_KEY_PATH` |
| Spreadsheet IDs | `GSHEET_SUPPORT_REFUNDS_DISPUTES_ID`, `GSHEET_RESTAURANT_COMMISSION_CONTRACTS_ID`, `GSHEET_MARKETING_CAMPAIGN_PROMOS_ID`, `GSHEET_COURIER_SHIFTS_INCENTIVES_ID` |

Add `SOURCE_AWS_PROFILE` and `S3_SOURCE_PREFIX` manually if they are missing from the template. Set the prefix to the path immediately above `app_events/` and `driver_gps_pings/`. Configure both named AWS profiles locally. Share each spreadsheet with the service account as a viewer and keep its JSON key outside the repository.

## Following a batch into S3

The [shared ingestion function](ingestion/extraction/ingest.py) converts UUID values to strings, adds six audit fields and writes a Parquet file to the destination bucket. It returns the object key and row count so the caller can log exactly what landed.

| Question | Fields to inspect |
| --- | --- |
| Which dataset produced this row? | `source_system` and `source_object` |
| Which day does this batch cover? | `logical_date` |
| When did ingestion actually happen? | `ingested_at` in UTC |
| Which execution wrote it? | `run_id` and `attempt_number` |

For example, if the October 1 GPS partition arrives on October 3, process it with October 1 as its logical date. The object lands under `year=2026/month=10/day=01/` and the ingestion timestamp records the October 3 run.

A retry for the same source, object and date writes to the same key. The current object reflects the latest successful write. With bucket versioning enabled, previous versions remain available. Replaying a live spreadsheet or database query reads its current contents, so use the original snapshot when you need to reproduce a historical result.

## AWS infrastructure

[Terraform bootstrap](terraform/bootstrap/) creates the versioned S3 bucket that stores Terraform state. The [infrastructure configuration](terraform/infra/) uses that backend and provisions the raw bucket in `eu-central-1` with versioning, server-side encryption and public access blocked.

For a separate deployment, choose globally unique bucket names, match the backend bucket to the bootstrap resource and review the IAM policy against the Python writer’s destination prefix. The current configuration includes Airbyte-specific IAM resources. Review the plan before applying changes, especially because the raw bucket allows destructive removal of its contents through Terraform.

## Inspect the local Airflow configuration

Run these commands from the repository root with Docker Compose installed. They validate the configuration and list the services without starting containers.

```bash
docker compose -f airflow/docker-compose.yaml config --quiet
docker compose -f airflow/docker-compose.yaml config --services
```

The [Compose file](airflow/docker-compose.yaml) builds the [Airflow image](airflow/Dockerfile). The image currently installs the Airbyte provider. Running the daily workflow also requires the Python extraction dependencies, the DAG definitions, a dbt project and access to the configured sources from the worker.
