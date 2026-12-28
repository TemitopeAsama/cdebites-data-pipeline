# CDEBites data pipeline

CDEBites combines food delivery orders, payment attempts, support tickets and courier shifts to answer a practical question. **How much does a delivered order contribute after discounts, approved refunds and courier costs?**

Start with [`fct_orders`](dbt/models/marts/core/fct_orders.sql) for order economics. Use the other facts to investigate individual items, payment attempts, refund tickets and shifts. An order with three items and two payment attempts produces six rows if you join both detail tables directly. The [intermediate models](dbt/models/intermediate/) aggregate each detail source by order before combining the results.

## From source to report

```mermaid
flowchart LR
    DB[Supabase] --> PY[Python extractors]
    S3[S3 telemetry] --> PY
    GS[Google Sheets] --> PY
    AF[Airflow manual run] -. triggers .-> PY
    PY --> B[(S3 bronze Parquet)]
    B --> ST[12 staging views]
    ST --> INT[9 intermediate models]
    INT --> CORE[Core facts and dimensions]
    ST --> CORE
```

The [bronze ingestion DAG](airflow/dags/bronze_ingestion.py) runs on demand. It takes six database snapshots and four spreadsheet snapshots, then covers two daily telemetry datasets for October 1–31, 2026. Check the date range before triggering a new backfill. The DAG writes Parquet to S3. Run dbt separately to build the DuckDB views.

The [staging models](dbt/models/staging/) standardize source values. For example, both orders and campaigns trim and uppercase promo codes before matching. A matching code identifies a campaign. Check `is_within_campaign_period` and `meets_minimum_subtotal` separately to assess eligibility.

## Core schema

The diagram shows the main joins and logical keys in the [core mart](dbt/models/marts/core/). DuckDB views do not enforce these keys. The detail facts also carry user, restaurant, date and time keys for direct reporting.

```mermaid
erDiagram
    dim_users ||--o{ fct_orders : places
    dim_restaurants ||--o{ fct_orders : receives
    dim_couriers |o--o{ fct_orders : delivers
    dim_promotions |o--o{ fct_orders : matches
    dim_date ||--o{ fct_orders : "placement date"
    dim_time ||--o{ fct_orders : "placement minute"
    fct_orders ||--o{ fct_order_items : contains
    fct_orders ||--o{ fct_payments : "payment attempts"
    fct_orders |o--o{ fct_refunds : "support tickets"
    dim_couriers ||--o{ fct_courier_shifts : works
    dim_date ||--o{ fct_courier_shifts : "start date"
    dim_time ||--o{ fct_courier_shifts : "start minute"

    dim_users {
        varchar user_id PK
        date signup_date
    }
    dim_restaurants {
        varchar restaurant_id PK
        varchar restaurant_name
    }
    dim_couriers {
        varchar courier_id PK
        varchar vehicle_type
    }
    dim_promotions {
        varchar campaign_promo_id PK
        varchar promo_code
    }
    dim_date {
        integer date_key PK
        date date_day
    }
    dim_time {
        bigint time_key PK
        time time_of_day
    }
    fct_orders {
        varchar order_id PK
        varchar user_id FK
        varchar restaurant_id FK
        varchar courier_id FK
        varchar campaign_promo_id FK
        integer date_key FK
        bigint time_key FK
    }
    fct_order_items {
        varchar order_item_id PK
        varchar order_id FK
    }
    fct_payments {
        varchar payment_id PK
        varchar order_id FK
    }
    fct_refunds {
        varchar ticket_id PK
        varchar order_id FK
        boolean has_matching_order
    }
    fct_courier_shifts {
        varchar shift_id PK
        varchar courier_id FK
        integer date_key FK
        bigint time_key FK
    }
```

### Choosing a fact table

| Model | One row per | Date and time refer to | What to check |
| --- | --- | --- | --- |
| [`fct_orders`](dbt/models/marts/core/fct_orders.sql) | Order | Placement | Delivery time, discounts and estimated contribution |
| [`fct_order_items`](dbt/models/marts/core/fct_order_items.sql) | Order line | Parent order placement | Recorded line total versus quantity × unit price |
| [`fct_payments`](dbt/models/marts/core/fct_payments.sql) | Payment attempt | Payment creation | Successful collections, failures and retries |
| [`fct_refunds`](dbt/models/marts/core/fct_refunds.sql) | Support ticket | Ticket creation | Approved versus pending amounts and tickets without a matching order |
| [`fct_courier_shifts`](dbt/models/marts/core/fct_courier_shifts.sql) | Courier shift | Shift start | Deliveries per hour and unallocated base cost |

`dim_date` covers 2026–2030 with integer YYYYMMDD keys. `dim_time` covers all 1,440 minutes with integer HHMM keys. A refund created on Tuesday for a Monday order appears on Tuesday in ticket reporting and contributes to Monday’s order economics once approved.

### Estimating contribution

For delivered orders, [estimated platform revenue](dbt/models/intermediate/int_orders_profitability.sql) equals restaurant commission plus the delivery fee. Subtract the discount and approved refunds to get contribution before delivery costs. Subtract the allocated courier base cost to get estimated contribution profit.

[Shift matching](dbt/models/intermediate/int_orders_delivery_costs.sql) uses the courier ID and delivery timestamp, including the shift start and excluding the end. Each matched delivery receives an equal share of the shift’s base cost. The estimate excludes peak bonuses. Orders without shift coverage have null contribution profit, so report coverage alongside totals.

```sql
select
    d.date_day,
    count(*) as delivered_orders,
    count(o.estimated_contribution_profit) as orders_with_profit_estimate,
    count(*) filter (where not o.has_shift_coverage) as uncovered_orders,
    sum(o.estimated_contribution_profit) as estimated_contribution
from fct_orders o
join dim_date d on o.date_key = d.date_key
where o.is_delivered
group by d.date_day
order by d.date_day
```

Before reporting, compare `count(*)` with `count(distinct order_id)` in `fct_orders`. Repeated snapshots, overlapping contracts or shifts, and reused campaign codes can multiply rows. Investigate unmatched tickets with `has_matching_order = false` in `fct_refunds`. The staging relationship test warns on those tickets, while a null order ID fails validation.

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

## Build the core mart

The [dbt project](dbt/dbt_project.yml) uses DuckDB. Create a local `dbt/profiles.yml` if you do not already have one. Replace the example AWS profile with a named profile that can read the bronze bucket.

```yaml
cdebites:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: cdebites.duckdb
      threads: 1
      extensions: [httpfs, aws]
      secrets:
        - type: s3
          provider: credential_chain
          chain: config
          profile: your-reader-profile
          region: eu-central-1
```

The [source definitions](dbt/models/staging/) read `s3://cdebites-raw/bronze/`. If you change the destination bucket, update the three source YAML files too. The Python variable `S3_RAW_BUCKET` only controls writes.

From the repository root, run these commands after ingestion. The leading `+` includes staging and intermediate dependencies. The build runs the selected models and their associated tests.

```bash
cd dbt
uv run dbt debug --profiles-dir .
uv run dbt build --profiles-dir . --select +path:models/marts/core
uv run dbt show --profiles-dir . --select fct_orders --limit 5
```

Use the [profiling analyses](dbt/analyses/profiling/) to investigate source keys, failed casts and business rules. The finance, marketing and operations folders contain placeholders for future summaries.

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

The [Compose file](airflow/docker-compose.yaml) builds the [Airflow image](airflow/Dockerfile) and exposes the UI on [port 8080](http://localhost:8080). The current image installs the Airbyte provider. To run the Python DAG in Compose, make the ingestion package, its dependencies and the source credentials available to the worker.
