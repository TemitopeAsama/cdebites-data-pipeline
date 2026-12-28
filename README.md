# CDEBites data platform

How much does a food delivery order contribute after discounts, refunds and courier costs? CDEBites connects orders in Supabase, mobile telemetry in Amazon S3 and operational records in Google Sheets so analysts can follow a transaction from checkout to delivery and settlement.

**12 source datasets · 46 dbt models · 6 dimensions · 7 facts · 10 department reports · 204 tests defined**

[Business questions](#business-questions) · [Architecture](#architecture) · [Core schema](#core-schema) · [Reports](#department-reports) · [Run locally](#run-locally) · [CI/CD](#continuous-integration-and-delivery) · [Key findings](#key-findings)

## The business problem

An order can be paid on a second attempt, delivered during a courier’s evening shift and refunded days later. The restaurant’s commission depends on the contract in force when the customer ordered. Each team sees a different part of that history.

Even a correct join can give the wrong answer. An order with three items and two payment attempts produces six rows if both detail tables are joined directly to the order. Summing the order total then counts it six times. CDEBites aggregates each detail source independently and keeps the original records available for investigation.

## Business questions

| Question | Where to start | How to interpret the result |
| --- | --- | --- |
| Which delivered orders cover their costs? | [Order profitability](dbt/models/intermediate/int_orders_profitability.sql) | Compare estimated contribution and the proportion of orders with a matched shift. |
| Where does delivery time accumulate? | [Order milestones](dbt/models/marts/core/fct_orders.sql) | Compare placement to delivery, preparation to pickup, and pickup to delivery. Time before pickup can include courier waiting. |
| Do promoted orders qualify? | [Campaign matching](dbt/models/intermediate/int_orders_promotions.sql) | Compare the recorded discount with the expected amount, campaign dates and minimum subtotal. |
| Which records need investigation? | [Profiling analyses](dbt/analyses/profiling/) | Trace repeated GPS IDs, unmatched refunds, invalid casts and unexpected order totals back to bronze data. |

## Architecture

![Supabase, Google Sheets and S3 feed bronze Parquet, dbt views and ten reports.](docs/diagrams/architecture.png)

<details>
<summary>View in Mermaid</summary>

```mermaid
---
config:
  theme: redux-dark-color
---
flowchart TB
    SUP["Supabase"] --> LOAD["Bronze ingestion"]
    GS["Google Sheets"] --> LOAD
    S3["S3 telemetry"] --> BACK["Telemetry backfill"]
    LOAD --> LAKE[("Bronze Parquet")]
    BACK --> LAKE
    LAKE --> ST["12 staging"]
    ST --> INT["11 intermediate"]
    ST --> CORE["13 core views"]
    INT --> CORE
    CORE --> FIN["Finance · 3"]
    CORE --> MKT["Marketing · 3"]
    CORE --> OPS["Operations · 4"]
    INT -->|Tracking by order| OPS

    classDef violet stroke:#ef78ff,stroke-width:2px,fill:#111113,color:#fafafa
    classDef teal stroke:#20dfc8,stroke-width:2px,fill:#111113,color:#fafafa
    classDef orange stroke:#ff953b,stroke-width:2px,fill:#111113,color:#fafafa
    classDef cyan stroke:#12d7f5,stroke-width:2px,fill:#111113,color:#fafafa
    classDef green stroke:#35df80,stroke-width:2px,fill:#111113,color:#fafafa
    class SUP,GS,S3 violet
    class LOAD,BACK teal
    class LAKE orange
    class ST,INT,CORE cyan
    class FIN,MKT,OPS green
```

</details>

Python extracts batches into dated Parquet files. DuckDB reads those files directly from S3, and dbt defines the joins, calculations and tests. The Airflow orchestrator waits for the database and spreadsheet loads before triggering dbt. Run the telemetry backfill separately before the first build. The operations mart combines individual GPS pings from the core layer with order-level tracking summaries from the intermediate layer.

### Technology stack

| Component | Responsibility |
| --- | --- |
| Python 3.14, psycopg, boto3, gspread | Read PostgreSQL tables, S3 partitions and worksheets. |
| pandas and PyArrow | Assemble batches, add audit fields and serialize Parquet. |
| Amazon S3 | Store bronze data by source, object and logical date. |
| Apache Airflow and Docker Compose | Schedule ingestion and dbt with LocalExecutor. PostgreSQL stores Airflow metadata. |
| dbt Core, dbt-duckdb and DuckDB | Query external Parquet, build views and test relationships. |
| Terraform | Provision the versioned bucket and S3 state backend. |
| uv and sqlfmt | Manage the local Python environment and check staged SQL before commits. |

### Runtime architecture

The [root Dockerfile](Dockerfile) packages the Python extractors, DAGs and dbt project in an Airflow 3.4.1 image running Python 3.14. [Docker Compose](airflow/docker-compose.yaml) runs the scheduler, API server, DAG processor and triggerer alongside PostgreSQL 16. LocalExecutor runs tasks on the scheduler host. The triggerer handles waits between DAG runs.

PostgreSQL stores run history and task state. DuckDB runs the analytical queries against S3. The local `dbt/` directory is mounted at `/opt/airflow/dbt`, so the host and containers share the same models and DuckDB file.

## Project structure

```text
cdebites-data-pipeline/
├── Dockerfile                         Airflow image with ingestion and dbt
├── airflow/
│   ├── docker-compose.yaml            Airflow services and PostgreSQL
│   └── dags/                          Orchestration, ingestion, backfill and dbt
├── ingestion/
│   ├── extraction/                    Source readers and shared ingestion step
│   └── common/                        AWS sessions, database settings, audit and storage
├── dbt/
│   ├── analyses/profiling/            20 diagnostic queries
│   ├── macros/                        Snapshot selection and data profiling
│   └── models/
│       ├── staging/                   Source definitions and cleaned views
│       ├── intermediate/              Orders, costs, sessions and GPS summaries
│       └── marts/                     Core schema and department reports
├── notebooks/                         Source exploration and Parquet previews
├── terraform/                         Remote state and S3 infrastructure
├── docs/                              Design decisions and profiling notes
└── .githooks/pre-commit               Staged SQL format check
```

## Pipeline by layer

### 1. Extract the source data

| Source | What the pipeline reads | How it selects data |
| --- | --- | --- |
| Supabase PostgreSQL | `couriers`, `restaurants`, `users`, `orders`, `order_items`, `payments` | The Python extractor reads a full table from the `cde_capstone_project` schema using a read-only connection. |
| Amazon S3 | `app_events`, `driver_gps_pings` | Each task selects a single day of Parquet files and records the original object key in `source_file`. |
| Google Sheets | Support refunds and disputes, restaurant commission contracts, marketing campaigns and promotions, courier shifts and incentives | Each run takes a full snapshot of the first worksheet unless a tab title is supplied. |

The [source profiling notebooks](notebooks/) document the initial exploration of each system. The [decision log](docs/decisions.md) explains why the project uses Python for extraction and how it handles changes over time.

### 2. Write the bronze batch

The [shared ingestion function](ingestion/extraction/ingest.py) converts UUID values to strings, adds six audit fields and writes a Parquet file to the destination bucket. It returns the object key and row count so the caller can log exactly what landed.

| Question | Fields to inspect |
| --- | --- |
| Which dataset produced this row? | `source_system` and `source_object` |
| Which day does this batch cover? | `logical_date` |
| When did ingestion actually happen? | `ingested_at` in UTC |
| Which execution wrote it? | `run_id` and `attempt_number` |

For example, if the October 1 GPS partition arrives on October 3, process it with October 1 as its logical date. The object lands under `year=2026/month=10/day=01/` and the ingestion timestamp records the October 3 run.

A retry for the same source, object and date writes to the same key. The current object reflects the latest successful write. With bucket versioning enabled, previous versions remain available. Replaying a live spreadsheet or database query reads its current contents, so use the original snapshot when you need to reproduce a historical result.

### 3. Standardize and test the sources

Orders and support tickets each use the [latest snapshot](dbt/macros/latest_snapshot.sql) for their own source. The macro keeps every row from the maximum logical date, including any duplicates within that batch.

[Staging](dbt/models/staging/) converts spreadsheet values to dates and decimals, standardizes status labels and trims and uppercases promotion codes on both sides of the campaign join. [GPS staging](dbt/models/staging/s3_telemetry/stg_driver_gps_pings.sql) keeps the earliest received record for each ping ID, using ingestion time to break ties, and maps a heading of 360° to 0°.

### 4. Reconstruct each order

[Intermediate models](dbt/models/intermediate/) total items, payment attempts and support tickets by order. They match the restaurant contract valid on the placement date and the courier shift active at delivery. Inspect `matching_contract_count` in [order commissions](dbt/models/intermediate/int_orders_commissions.sql) for missing or overlapping contracts. Approved and pending refunds remain separate.

### 5. Reconstruct sessions and courier activity

[App sessions](dbt/models/intermediate/int_app_sessions.sql) group events by session ID and keep the first timestamp for each step from app open to order placement. [Courier telemetry](dbt/models/intermediate/int_courier_telemetry.sql) groups pings by order and courier. It measures the span between first and last ping and records whether any ping reported delivery.

### 6. Publish the reporting views

The seven facts preserve different levels of detail. Start with orders for contribution analysis, then inspect lines, payment attempts, support tickets, shifts, sessions or GPS pings. The [schema](#core-schema) identifies which keys to use.

## Airflow orchestration

Trigger `telemetry_backfill` for the historical partitions. At 02:00 UTC each day, [`pipeline_orchestrator`](airflow/dags/orchestrator.py) runs [`bronze_ingestion`](airflow/dags/bronze_ingestion.py) and waits for it to succeed before starting [`dbt_transformation`](airflow/dags/dbt_transformation.py). Both ingestion DAGs run one task at a time and allow two retries with a two-minute delay.

| Task group | Tasks | Logical date |
| --- | ---: | --- |
| `supabase` | 6 | Run date, one full table per task |
| `google_sheets` | 4 | Run date, one spreadsheet per task |
| `app_events` and `driver_gps_pings` | 62 | Two datasets × 31 daily partitions from October 1–31, 2026 |

Review the [backfill dates](airflow/dags/telemetry_backfill.py) before triggering the DAG. If one day fails, use the task ID to locate the dataset and date, verify the source files, then clear that task to retry it. Check the returned object key and row count before building the views.

## Core schema

These diagrams show the main joins and logical keys in the [core mart](dbt/models/marts/core/). DuckDB views do not enforce these keys. Tables repeat across views to show how the same keys connect them. Each view shows selected columns. The table below explains which timestamp each fact uses.

### Orders and transactions

![Order keys link customers, restaurants and promotions to items, payments and refunds.](docs/diagrams/orders.png)

<details>
<summary>View in Mermaid</summary>

```mermaid
---
config:
  theme: redux-dark-color
---
erDiagram
    direction TB
    DIM_USERS ||--o{ FCT_ORDERS : places
    DIM_RESTAURANTS ||--o{ FCT_ORDERS : receives
    DIM_PROMOTIONS |o--o{ FCT_ORDERS : matches
    FCT_ORDERS ||--o{ FCT_ORDER_ITEMS : contains
    FCT_ORDERS ||--o{ FCT_PAYMENTS : "payment attempts"
    FCT_ORDERS |o--o{ FCT_REFUNDS : "support tickets"
    DIM_USERS {
        varchar user_id PK
        date signup_date
    }
    DIM_RESTAURANTS {
        varchar restaurant_id PK
        varchar restaurant_name
    }
    DIM_PROMOTIONS {
        varchar campaign_promo_id PK
        varchar promo_code
    }
    FCT_ORDERS {
        varchar order_id PK
        varchar user_id FK
        varchar restaurant_id FK
        varchar courier_id FK
        varchar campaign_promo_id FK
        integer date_key FK
        bigint time_key FK
    }
    FCT_ORDER_ITEMS {
        varchar order_item_id PK
        varchar order_id FK
    }
    FCT_PAYMENTS {
        varchar payment_id PK
        varchar order_id FK
    }
    FCT_REFUNDS {
        varchar ticket_id PK
        varchar order_id FK
        boolean has_matching_order
    }
```

</details>

### Sessions and GPS pings

![App sessions and courier GPS pings connect to orders.](docs/diagrams/telemetry.png)

<details>
<summary>View in Mermaid</summary>

```mermaid
---
config:
  theme: redux-dark-color
---
erDiagram
    direction TB
    DIM_USERS ||--o{ FCT_APP_SESSIONS : starts
    FCT_ORDERS ||--o{ FCT_APP_SESSIONS : "linked sessions"
    FCT_ORDERS ||--o{ FCT_DRIVER_GPS_PINGS : "tracked by"
    DIM_COURIERS ||--o{ FCT_DRIVER_GPS_PINGS : sends
    DIM_USERS {
        varchar user_id PK
        date signup_date
    }
    DIM_COURIERS {
        varchar courier_id PK
        varchar vehicle_type
    }
    FCT_ORDERS {
        varchar order_id PK
        varchar user_id FK
        varchar courier_id FK
    }
    FCT_APP_SESSIONS {
        varchar session_id PK
        varchar user_id FK
        varchar order_id FK
        boolean is_correctly_sequenced
    }
    FCT_DRIVER_GPS_PINGS {
        varchar ping_id PK
        varchar order_id FK
        varchar courier_id FK
        boolean has_delivery_status_mismatch
    }
```

</details>

### Couriers, shifts and time keys

![Orders and courier shifts share courier, calendar and minute dimensions.](docs/diagrams/shifts.png)

<details>
<summary>View in Mermaid</summary>

```mermaid
---
config:
  theme: redux-dark-color
---
erDiagram
    direction TB
    DIM_COURIERS |o--o{ FCT_ORDERS : delivers
    DIM_DATE ||--o{ FCT_ORDERS : "placement date"
    DIM_TIME ||--o{ FCT_ORDERS : "placement minute"
    DIM_COURIERS ||--o{ FCT_COURIER_SHIFTS : works
    DIM_DATE ||--o{ FCT_COURIER_SHIFTS : "start date"
    DIM_TIME ||--o{ FCT_COURIER_SHIFTS : "start minute"
    DIM_DATE {
        integer date_key PK
        date date_day
    }
    DIM_COURIERS {
        varchar courier_id PK
        varchar vehicle_type
    }
    DIM_TIME {
        bigint time_key PK
        time time_of_day
    }
    FCT_ORDERS {
        varchar order_id PK
        varchar courier_id FK
        integer date_key FK
        bigint time_key FK
    }
    FCT_COURIER_SHIFTS {
        varchar shift_id PK
        varchar courier_id FK
        integer date_key FK
        bigint time_key FK
    }
```

</details>

### Choosing a fact table

| Model | One row per | Date and time refer to | What to check |
| --- | --- | --- | --- |
| [`fct_orders`](dbt/models/marts/core/fct_orders.sql) | Order | Placement | Delivery time, discounts and estimated contribution |
| [`fct_order_items`](dbt/models/marts/core/fct_order_items.sql) | Order line | Parent order placement | Recorded line total versus quantity × unit price |
| [`fct_payments`](dbt/models/marts/core/fct_payments.sql) | Payment attempt | Payment creation | Successful collections, failures and retries |
| [`fct_refunds`](dbt/models/marts/core/fct_refunds.sql) | Support ticket | Ticket creation | Approved versus pending amounts and tickets without a matching order |
| [`fct_courier_shifts`](dbt/models/marts/core/fct_courier_shifts.sql) | Courier shift | Shift start | Deliveries per hour and unallocated base cost |
| [`fct_app_sessions`](dbt/models/marts/core/fct_app_sessions.sql) | App session | First order placement event | Missing steps, event sequence and time to checkout |
| [`fct_driver_gps_pings`](dbt/models/marts/core/fct_driver_gps_pings.sql) | Deduplicated GPS ping | Device timestamp | Reception latency, courier assignment and delivery status |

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

## Department reports

Each link opens the SQL defining the report. The middle column tells you which records you can compare directly.

| Finance | One row per | Measures |
| --- | --- | --- |
| [Daily financial performance](dbt/models/marts/finance/mart_daily_financial_performance.sql) | Order placement date | Delivered merchandise value, commission, discounts, approved refunds and contribution coverage |
| [Restaurant profitability](dbt/models/marts/finance/mart_restaurant_profitability.sql) | Restaurant | Platform revenue, allocated delivery cost and contribution on covered orders |
| [Payment performance](dbt/models/marts/finance/mart_payment_performance.sql) | Payment date, method and currency | Attempts, distinct orders, success rate and successful collections |

| Marketing | One row per | Measures |
| --- | --- | --- |
| [Campaign performance](dbt/models/marts/marketing/mart_campaign_performance.sql) | Campaign promotion | Redemptions, minimum subtotal violations, out-of-period use and delivery completion |
| [Customer performance](dbt/models/marts/marketing/mart_customer_performance.sql) | Customer | Delivered spend, promotional order share and repeat purchases |
| [App journey](dbt/models/marts/marketing/mart_app_journey_performance.sql) | Order event date | Sessions reaching each step, event completeness and average step durations |

| Operations | One row per | Measures |
| --- | --- | --- |
| [Daily order performance](dbt/models/marts/operations/mart_daily_order_performance.sql) | Order placement date | Completion, cancellations, outstanding orders and median delivery time |
| [Restaurant performance](dbt/models/marts/operations/mart_restaurant_performance.sql) | Restaurant | Actual preparation time compared with the restaurant reference |
| [Courier performance](dbt/models/marts/operations/mart_courier_performance.sql) | Courier | Assigned orders, shift coverage, deliveries per hour and unallocated costs |
| [Courier telemetry](dbt/models/marts/operations/mart_courier_telemetry_performance.sql) | Courier | Ping latency, accuracy, tracking duration and GPS delivery confirmations |

**Reading the app journey.** Completeness counts sessions with five distinct event types. Duration averages include only sessions whose five timestamps are in sequence. The tests require an order ID, so this report cannot establish how many visitors abandoned the app before ordering.

**Reading delivery confirmations.** The GPS confirmation rate divides tracked orders with a delivered ping by tracked orders. A courier can have a high confirmation rate even when some deliveries lack tracking. Compare it with delivery counts in the courier performance report.

## Data quality and validation

dbt defines **204 data tests** across [staging](dbt/models/staging/_staging.yml) (65), [intermediate](dbt/models/intermediate/_intermediate.yml) (25), [core](dbt/models/marts/core/_core.yml) (81), [finance](dbt/models/marts/finance/_finance.yml) (10), [marketing](dbt/models/marts/marketing/_marketing.yml) (11) and [operations](dbt/models/marts/operations/_operations.yml) (12). Run the checks against your snapshot before publishing results.

| Check | What a failure means |
| --- | --- |
| Unique and non-null IDs | A duplicate snapshot or missing identifier may change the number of rows after a join. |
| Refund-to-order relationship | A populated order ID without a match raises a warning. A missing order ID fails the non-null test. |
| Session and GPS order references | A missing or unknown order ID fails the core fact checks. The left joins retain those records for investigation. |
| Courier tracking | The summary groups by order and courier. Its unique order ID test flags orders tracked by more than one courier. |
| Delivery cost allocation | Multiple matching shifts can duplicate delivered orders. Compare allocated and unallocated cost by shift. |

Use [key integrity](dbt/analyses/profiling/key_integrity.sql) to separate missing keys from duplicate occurrences. Use [relationship profiling](dbt/analyses/profiling/referential_integrity.sql) to count orphan rows. For GPS retries, [compare the payloads](dbt/analyses/profiling/s3_telemetry/profile_gps_duplicates.sql) before deciding whether the duplicates represent the same reading.

## Run locally

### Prerequisites

Use Git and uv for local development. Choose a run path based on the data you have.

| Goal | Requirements | Start here |
| --- | --- | --- |
| Verify the Python setup | Python 3.14 and uv | [Offline check](#check-the-pipeline-without-credentials) |
| Query existing bronze files | AWS read access to the bronze bucket | [DuckDB profile](#configure-duckdb), then [local dbt build](#build-locally-with-dbt) |
| Run ingestion and reporting | Docker with Compose, source credentials and S3 read/write access | [Source configuration](#connect-the-sources), [DuckDB profile](#configure-duckdb) and [Airflow startup](#start-airflow-with-docker-compose) |

```bash
git clone https://github.com/TemitopeAsama/cdebites-data-pipeline.git
cd cdebites-data-pipeline
uv sync --locked
```

### Check the pipeline without credentials

This example creates a single order in memory, adds audit metadata and prints its destination key. It makes no cloud requests and writes no data.

```bash
.venv/bin/python - <<'PY'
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

### Provision AWS infrastructure

[Terraform bootstrap](terraform/bootstrap/) creates the versioned S3 bucket that stores Terraform state. The [infrastructure configuration](terraform/infra/) uses that backend and provisions the raw bucket in `eu-central-1` with versioning, server-side encryption and public access blocked.

The backend bucket must match the bucket created by bootstrap. The raw bucket has `force_destroy` enabled, so destroying it can also remove stored objects and versions.

### Authentication and access

| Identity | Access required |
| --- | --- |
| Supabase user | Read the six tables in `cde_capstone_project`. |
| Google service account | Read the four spreadsheets shared with its email address. |
| Source AWS profile | List the telemetry prefix and read Parquet objects. |
| Destination AWS profile | Write bronze objects to the destination bucket. |
| DuckDB reader | List and read the bronze prefixes referenced by dbt. |

Keep the service account key outside the checkout. The local `.env` and `dbt/profiles.yml` are ignored by Git. Compose mounts the host AWS directory and Google key read-only. Use an absolute host path for the Google key. Inside Airflow the key is available at `/opt/airflow/secrets/google.json`.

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
| Airflow API | `AIRFLOW_JWT_SECRET` shared by all Airflow services |

Set `S3_SOURCE_PREFIX` to the path above `app_events/` and `driver_gps_pings/`. Configure the named AWS profiles under `~/.aws/`. Share each spreadsheet with the Google service account as a viewer.

Compose requires `AIRFLOW_JWT_SECRET` in the root `.env`. To generate it once when the variable is absent, run the following from the repository root.

```bash
grep -q '^AIRFLOW_JWT_SECRET=' .env || printf '\nAIRFLOW_JWT_SECRET=%s\n' "$(openssl rand -hex 32)" >> .env
```

### Configure DuckDB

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

The [source definitions](dbt/models/staging/) read `s3://cdebites-raw/bronze/`. The bucket in each source YAML file must match the destination configured in `S3_RAW_BUCKET`. Keep credentials in the AWS profile. The image excludes the local profile. Compose makes it available through the `dbt/` mount.

### Start Airflow with Docker Compose

Run the following from the repository root. Compose expects a prebuilt image named `cdebites-pipeline:0.1.0`. The one-off initialization service migrates the Airflow metadata database.

```bash
docker build -t cdebites-pipeline:0.1.0 .
docker compose --env-file .env -f airflow/docker-compose.yaml config --quiet
docker compose --env-file .env -f airflow/docker-compose.yaml up -d --wait postgres
docker compose --env-file .env -f airflow/docker-compose.yaml run --rm airflow-init
docker compose --env-file .env -f airflow/docker-compose.yaml up -d \
  airflow-apiserver airflow-scheduler airflow-dag-processor airflow-triggerer
docker compose --env-file .env -f airflow/docker-compose.yaml ps
```

Open the [Airflow UI](http://127.0.0.1:8080). New DAGs start paused.

1. If the October 2026 telemetry partitions are missing, unpause and trigger `telemetry_backfill`. Wait for both dataset groups to finish.
2. Unpause `bronze_ingestion` and `dbt_transformation` so they can accept runs from the orchestrator.
3. Unpause `pipeline_orchestrator` for the daily 02:00 UTC schedule. To run immediately, trigger it from the UI if no run is active.

Task logs are under `airflow/logs/`. To stop the stack while retaining the PostgreSQL volume, run `docker compose --env-file .env -f airflow/docker-compose.yaml down`.

### Run ingestion without Airflow

The [Python runner](ingestion/run_ingestion.py) reads the six tables, four spreadsheets and both October telemetry datasets. It writes to the configured S3 destination. Skip this step when using existing bronze files.

```bash
PYTHONPATH=. uv run python ingestion/run_ingestion.py
```

### Build locally with dbt

The orchestrator already runs `dbt build`. For an independent local build, wait until Airflow has finished writing to the shared DuckDB file.

From the repository root, run these commands after ingestion. The full build follows dependencies and runs tests across all layers.

```bash
cd dbt
uv run dbt debug --profiles-dir .
uv run dbt build --profiles-dir .
uv run dbt show --profiles-dir . --select fct_orders --limit 5
```

### Inspect the daily finance report

From `dbt/`, preview the daily finance report after the build.

```bash
uv run dbt show --profiles-dir . --select mart_daily_financial_performance --limit 5
```

Read `covered_contribution_profit` alongside `profit_coverage_pct`. If 80 of 100 delivered orders have a profit estimate, the total covers those 80 orders. Check coverage before attributing a change in daily contribution to restaurant or courier performance.

### Validate the build

To rerun just the checks on existing views, use the following command from `dbt/`.

```bash
uv run dbt test --profiles-dir .
```

To enable the [SQL format check](.githooks/pre-commit) in a fresh clone with no existing hook configuration, run `git config --local core.hooksPath .githooks` from the repository root.

## Continuous integration and delivery

[GitHub Actions](.github/workflows/ci-cd.yml) checks pull requests into `main`, pushes to `main` and manual runs. The workflow uses synthetic data and requires no access to production sources.

| Gate | What it verifies |
| --- | --- |
| Python, DAGs and dbt | Locked dependencies, Ruff, SQL formatting, ingestion behavior, DAG dependencies, a full DuckDB build and Compose configuration |
| Terraform | Formatting and validation of both modules with the remote backend disabled |
| Container | Dependency consistency, Airflow and dbt commands, DAG loading and the synthetic build inside the release image with networking disabled |

The [test dataset](tests/bronze.sql) includes a failed payment followed by a successful one, an approved refund, a duplicate GPS ping and a five-step app session. The [integration test](tests/test_dbt.py) creates local Parquet files for all 12 sources, including two snapshots of orders and support tickets. It checks that the order contributes 5 after fees, discounts, the refund and allocated shift cost. This catches calculation errors even when every key is unique.

Run the application checks from the repository root with Python 3.14 and uv.

```bash
uv sync --locked --group dev
uv run --locked ruff check --select E,F,I --line-length 100 airflow/dags ingestion src tests
uvx --from shandy-sqlfmt==0.32.0 sqlfmt --check dbt/analyses dbt/macros dbt/models
uv run --locked python -m pytest -q
```

### Docker Hub releases

Configure `DOCKERHUB_USERNAME` and `DOCKERHUB_TOKEN` as GitHub Actions secrets for an account with write access to `cdebites-pipeline`. After all checks pass, pushes and manual runs at the current tip of `main` publish the tested image under both the full Git commit SHA and `latest`. Pull requests never publish.

Use the SHA tag to select a specific release. To run that image with the local Compose configuration, set `DOCKERHUB_USERNAME` and `COMMIT_SHA` in your shell and run the following instead of the local build step.

```bash
image="$DOCKERHUB_USERNAME/cdebites-pipeline:$COMMIT_SHA"
docker pull "$image"
docker tag "$image" cdebites-pipeline:0.1.0
```

Publishing leaves running services and AWS infrastructure unchanged.

## Key findings

These observations come from the saved bronze source profiles dated December 25, 2026. They describe that snapshot before staging and deduplication. Reproduce the counts with the [profiling queries](dbt/analyses/profiling/) against the same partitions.

| Observation | Implication for analysis |
| --- | --- |
| 15,500 orders, 38,754 line items and 17,327 payment records | Count orders at order grain. Compare collections using successful payments and reconcile by currency. The excess payment count alone does not establish how many orders were retried. |
| 19.99% of order rows lacked a delivery timestamp | Measure completed delivery time on delivered orders. Inspect status before interpreting a missing timestamp as a delay. |
| 72.37% of order rows had a null promo code | Separate orders with a code from those that match a campaign and satisfy its rules. |
| 80% of 77,490 app events had no order ID | Start funnel analysis with sessions. An inner join to orders would discard most events. |
| 120 restaurant records and 240 commission contract records | Match agreements by restaurant and effective date. A restaurant-only join risks counting an order more than once. |

### Limitations

- Contribution estimates assume the platform funds discounts. Pending refunds, peak bonuses and other operating expenses are excluded.
- A valid campaign period and minimum subtotal do not establish geographic eligibility. The current model exposes the target city without enforcing it.
- Preparation-to-pickup time includes any wait for pickup. Without a food-ready timestamp, that interval cannot isolate kitchen delays.
- Orders and support tickets use the latest logical date independently. Other full extracts can contain repeated business keys across dates, and a late source can leave related datasets on different snapshots.

## FinOps and operating costs

DuckDB uses local compute. The main AWS cost drivers are S3 storage, requests and data transferred to the machine running DuckDB. A view can scan remote files again on each query. Versioning also retains earlier objects after a retry.

Backfill costs depend on the number and size of partitions read. Retained S3 versions also contribute to storage costs when a batch is rerun.

## Engineering lessons

- **Choose the unit of analysis first.** A ticket, payment attempt and order answer different questions. Keep all three available and aggregate before joining.
- **Keep both business time and ingestion time.** A late GPS file belongs to its original partition. Its arrival time still matters when investigating gaps.
- **Keep missing costs visible.** A zero delivery cost would overstate contribution for an uncovered order. Returning null lets the report show how many estimates are missing.

## Author

[Temitope Asama](https://github.com/TemitopeAsama) · [CDEBites data pipeline](https://github.com/TemitopeAsama/cdebites-data-pipeline)
