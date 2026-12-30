
# CDEBites data platform

How much does a food delivery order contribute after discounts, refunds and courier costs? CDEBites connects orders in Supabase, mobile telemetry in Amazon S3 and operational records in Google Sheets so analysts can follow a transaction from checkout to delivery and settlement.

**12 source datasets · 46 dbt models · 6 dimensions · 7 facts · 10 department reports · 204 tests defined**

[Business questions](#business-questions) · [Architecture](#architecture) · [Project structure](#project-structure) · [Core schema](#core-schema) · [Reports](#department-reports) · [Run locally](#run-locally) · [CI/CD](#continuous-integration-and-delivery) · [Key findings](#key-findings)

## The business problem

An order can be paid on a second attempt, delivered during a courier’s evening shift and refunded days later. The restaurant’s commission depends on the contract in force when the customer ordered. Each team sees a different part of that history.

An order with three items and two payment attempts produces six rows in a direct join. CDEBites aggregates items and payments separately by order ID before joining them to the order. The line and payment facts retain the individual records.

## Business questions

| Question | Model or analysis | Measures |
| --- | --- | --- |
| Which delivered orders cover their costs? | [Order profitability](dbt/models/intermediate/int_orders_profitability.sql) | Estimated contribution and courier shift coverage |
| Where does delivery time accumulate? | [Order milestones](dbt/models/marts/core/fct_orders.sql) | Placement to delivery, preparation to pickup and pickup to delivery |
| Which promoted orders qualify? | [Campaign matching](dbt/models/intermediate/int_orders_promotions.sql) | Recorded and expected discounts, campaign dates and minimum subtotal |
| Which records differ from the expected format or relationships? | [Source profiles](dbt/analyses/profiling/) | Repeated GPS IDs, unmatched refunds, invalid casts and inconsistent order totals |

## Architecture

<a href="docs/diagrams/architecture.png">
  <img src="docs/diagrams/architecture.png" width="100%" alt="Daily Supabase and Google Sheets snapshots and a manual telemetry backfill feed S3 Parquet files. dbt and DuckDB build ten reporting views.">
</a>

Python extracts batches into dated Parquet files. DuckDB reads those files directly from S3, and dbt defines the joins, calculations and tests. The Airflow orchestrator waits for the database and spreadsheet loads before triggering dbt. A separate DAG loads historical telemetry. The operations mart combines individual GPS pings from the core layer with order-level tracking summaries from the intermediate layer.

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
├── .github/workflows/ci-cd.yml       GitHub Actions checks and Docker Hub releases
├── .githooks/pre-commit              SQL formatting check
├── .env.example                      Environment variable template
├── .dockerignore                     Docker build exclusions
├── .gitignore                        Git exclusions
├── .python-version                   Local Python version
├── Dockerfile                        Pipeline image used by Compose and CI
├── airflow/
│   ├── dags/
│   │   ├── orchestrator.py           Daily ingestion and dbt schedule
│   │   ├── bronze_ingestion.py       Supabase and Google Sheets snapshots
│   │   ├── telemetry_backfill.py     Historical app events and GPS pings
│   │   └── dbt_transformation.py     dbt build and tests
│   ├── docker-compose.yaml           Airflow services and PostgreSQL
│   └── Dockerfile                    Airflow image with the Airbyte provider
├── ingestion/
│   ├── common/                       Settings, audit fields and S3 storage
│   ├── extraction/                   Source readers and Parquet ingestion
│   └── run_ingestion.py              Standalone ingestion runner
├── dbt/
│   ├── analyses/profiling/           20 source profiling queries
│   ├── ci/profiles.yml               DuckDB profile for synthetic data
│   ├── dbt_project.yml               Model and project configuration
│   ├── macros/                       Snapshot selection and profiling
│   └── models/
│       ├── staging/                  12 source views and source definitions
│       ├── intermediate/             11 order, shift, session and tracking views
│       └── marts/
│           ├── core/                 6 dimensions and 7 facts
│           ├── finance/              3 finance reports
│           ├── marketing/            3 marketing reports
│           └── operations/           4 operations reports
├── terraform/
│   ├── bootstrap/                    S3 bucket for Terraform state
│   └── infra/                        Bronze storage and backend configuration
├── tests/
│   ├── bronze.sql                    Synthetic source data
│   ├── test_ingestion.py             Extraction and storage tests
│   ├── test_dags.py                  Airflow dependency tests
│   └── test_dbt.py                   DuckDB build and report assertions
├── docs/
│   ├── diagrams/                     Architecture and schema images
│   ├── architecture.md
│   ├── data-profiling.md
│   └── decisions.md
├── notebooks/                        Source and bronze data exploration
├── src/cdebites_data_pipeline/       Python package
├── pyproject.toml                    Project metadata and dependencies
├── uv.lock                           Locked dependency versions
└── README.md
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

| Question | Audit fields |
| --- | --- |
| Which dataset produced this row? | `source_system` and `source_object` |
| Which day does this batch cover? | `logical_date` |
| When did ingestion actually happen? | `ingested_at` in UTC |
| Which execution wrote it? | `run_id` and `attempt_number` |

An October 1 GPS partition ingested on October 3 retains October 1 as its logical date. The object lands under `year=2026/month=10/day=01/`, and `ingested_at` records the October 3 run.

A retry for the same source, object and date writes to the same key. S3 versioning retains earlier batches under that key.

### 3. Standardize and test the sources

Orders and support tickets each use the [latest snapshot](dbt/macros/latest_snapshot.sql) for their own source. The macro keeps every row from the maximum logical date, including any duplicates within that batch.

[Staging](dbt/models/staging/) converts spreadsheet values to dates and decimals, standardizes status labels and trims and uppercases promotion codes on both sides of the campaign join. [GPS staging](dbt/models/staging/s3_telemetry/stg_driver_gps_pings.sql) keeps the earliest received record for each ping ID, using ingestion time to break ties, and maps a heading of 360° to 0°.

### 4. Reconstruct each order

[Intermediate models](dbt/models/intermediate/) total items, payment attempts and support tickets by order. They match the restaurant contract valid on the placement date and the courier shift active at delivery. The [order commissions model](dbt/models/intermediate/int_orders_commissions.sql) records the number of active contracts in `matching_contract_count`. Approved and pending refunds remain separate.

### 5. Reconstruct sessions and courier activity

[App sessions](dbt/models/intermediate/int_app_sessions.sql) group events by session ID and keep the first timestamp for each step from app open to order placement. [Courier telemetry](dbt/models/intermediate/int_courier_telemetry.sql) groups pings by order and courier. It measures the span between first and last ping and records whether any ping reported delivery.

### 6. Publish the reporting views

The [core schema](#core-schema) contains seven fact tables and six dimensions. Ten reporting views summarize financial performance, marketing activity and operations.

## Airflow orchestration

The manually triggered [telemetry backfill](airflow/dags/telemetry_backfill.py) loads the historical partitions. At 02:00 UTC each day, [`pipeline_orchestrator`](airflow/dags/orchestrator.py) runs [`bronze_ingestion`](airflow/dags/bronze_ingestion.py) and waits for it to succeed before starting [`dbt_transformation`](airflow/dags/dbt_transformation.py). Both ingestion DAGs run one task at a time and allow two retries with a two-minute delay.

| Task group | Tasks | Logical date |
| --- | ---: | --- |
| `supabase` | 6 | Run date, one full table per task |
| `google_sheets` | 4 | Run date, one spreadsheet per task |
| `app_events` and `driver_gps_pings` | 62 | Two datasets × 31 daily partitions from October 1–31, 2026 |

## Core schema

The diagrams show selected columns and logical relationships in the [core mart](dbt/models/marts/core/). Shared dimensions appear in each diagram that references them.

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

### Fact table grain and timestamps

| Model | One row per | Date and time refer to | Measures and attributes |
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

For delivered orders, [estimated platform revenue](dbt/models/intermediate/int_orders_profitability.sql) equals restaurant commission plus the delivery fee. Estimated contribution profit equals that revenue less discounts, approved refunds and allocated courier base cost.

[Shift matching](dbt/models/intermediate/int_orders_delivery_costs.sql) uses the courier ID and delivery timestamp, including the shift start and excluding the end. Each matched delivery receives an equal share of the shift’s base cost. The estimate excludes peak bonuses. Orders without shift coverage have null contribution profit.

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

## Department reports

Each report links to its SQL definition and lists the unit represented by one row.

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

**App journey.** Completeness counts sessions with five distinct event types. Duration averages include sessions whose five timestamps are in sequence.

**Delivery confirmations.** The GPS confirmation rate divides tracked orders with a delivered ping by all tracked orders.

## Data quality and validation

dbt defines **204 data tests** across [staging](dbt/models/staging/_staging.yml) (65), [intermediate](dbt/models/intermediate/_intermediate.yml) (25), [core](dbt/models/marts/core/_core.yml) (81), [finance](dbt/models/marts/finance/_finance.yml) (10), [marketing](dbt/models/marts/marketing/_marketing.yml) (11) and [operations](dbt/models/marts/operations/_operations.yml) (12).

The profiling queries measure [missing and duplicate keys](dbt/analyses/profiling/key_integrity.sql), [unmatched references](dbt/analyses/profiling/referential_integrity.sql) and [payload differences between repeated GPS pings](dbt/analyses/profiling/s3_telemetry/profile_gps_duplicates.sql).

## Run locally

### Prerequisites

Local development uses Git, Python 3.14 and uv.

| Workflow | Requirements | Configuration |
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

### Authentication and access

| Identity | Access required |
| --- | --- |
| Supabase user | Read the six tables in `cde_capstone_project`. |
| Google service account | Read the four spreadsheets shared with its email address. |
| Source AWS profile | List the telemetry prefix and read Parquet objects. |
| Destination AWS profile | Write bronze objects to the destination bucket. |
| DuckDB reader | List and read the bronze prefixes referenced by dbt. |

Git ignores the local `.env` and `dbt/profiles.yml` files. Compose mounts the AWS directory and Google service account key read-only. The absolute host path in `GOOGLE_SERVICE_ACCOUNT_KEY_PATH` maps to `/opt/airflow/secrets/google.json` inside Airflow.

### Connect the sources

The pipeline reads its connection settings from the root `.env` file.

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

`S3_SOURCE_PREFIX` is the parent path of `app_events/` and `driver_gps_pings/`. AWS resolves the named profiles from `~/.aws/`. The Google service account has viewer access to each spreadsheet.

Airflow services share `AIRFLOW_JWT_SECRET`. This command generates a value when the entry is absent from `.env`.

```bash
grep -q '^AIRFLOW_JWT_SECRET=' .env || printf '\nAIRFLOW_JWT_SECRET=%s\n' "$(openssl rand -hex 32)" >> .env
```

### Configure DuckDB

The [dbt project](dbt/dbt_project.yml) reads its local DuckDB configuration from `dbt/profiles.yml`. In this example, `your-reader-profile` represents the AWS profile with read access to the bronze bucket.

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

The [source definitions](dbt/models/staging/) read `s3://cdebites-raw/bronze/`. The ingestion setting `S3_RAW_BUCKET` identifies the destination bucket. Compose mounts the local dbt profile through the `dbt/` directory.

### Start Airflow with Docker Compose

The following commands build `cdebites-pipeline:0.1.0` from the repository root, initialize the Airflow metadata database and start the services.

```bash
docker build -t cdebites-pipeline:0.1.0 .
docker compose --env-file .env -f airflow/docker-compose.yaml config --quiet
docker compose --env-file .env -f airflow/docker-compose.yaml up -d --wait postgres
docker compose --env-file .env -f airflow/docker-compose.yaml run --rm airflow-init
docker compose --env-file .env -f airflow/docker-compose.yaml up -d \
  airflow-apiserver airflow-scheduler airflow-dag-processor airflow-triggerer
docker compose --env-file .env -f airflow/docker-compose.yaml ps
```

The [Airflow UI](http://127.0.0.1:8080) lists four DAGs. New DAGs start paused.

| DAG | Trigger | Role |
| --- | --- | --- |
| `telemetry_backfill` | Manual | Loads the October 2026 telemetry partitions for the first build |
| `bronze_ingestion` | Orchestrator | Loads the six tables and four spreadsheets |
| `dbt_transformation` | Orchestrator | Builds and tests the views after ingestion succeeds |
| `pipeline_orchestrator` | Daily at 02:00 UTC or manual | Coordinates ingestion and transformation |

The daily schedule runs when the orchestrator and both child DAGs are unpaused.

Task logs are under `airflow/logs/`. The command `docker compose --env-file .env -f airflow/docker-compose.yaml down` stops the stack and retains the PostgreSQL volume.

### Run ingestion without Airflow

The [Python runner](ingestion/run_ingestion.py) reads the six tables, four spreadsheets and both October telemetry datasets. It writes to the configured S3 destination.

```bash
PYTHONPATH=. uv run python ingestion/run_ingestion.py
```

### Build locally with dbt

The local build reads the ingested Parquet files and runs model tests in dependency order. Airflow and the local CLI share the same DuckDB file.

```bash
cd dbt
uv run dbt debug --profiles-dir .
uv run dbt build --profiles-dir .
uv run dbt show --profiles-dir . --select fct_orders --limit 5
```

### Inspect the daily finance report

The following query returns the first rows of the daily finance report from the `dbt/` directory.

```bash
uv run dbt show --profiles-dir . --select mart_daily_financial_performance --limit 5
```

`covered_contribution_profit` sums estimates for covered orders. If 80 of 100 delivered orders have an estimate, `profit_coverage_pct` is 80% and the total covers those 80 orders.

### Validate the build

From `dbt/`, this command runs the tests against existing views.

```bash
uv run dbt test --profiles-dir .
```

The [pre-commit hook](.githooks/pre-commit) checks staged SQL formatting. Its repository-local Git setting is `core.hooksPath=.githooks`.

## Continuous integration and delivery

[GitHub Actions](.github/workflows/ci-cd.yml) checks pull requests into `main`, pushes to `main` and manual runs. The workflow uses synthetic data and requires no access to production sources.

| Gate | What it verifies |
| --- | --- |
| Python, DAGs and dbt | Locked dependencies, Ruff, SQL formatting, ingestion behavior, DAG dependencies, a full DuckDB build and Compose configuration |
| Terraform | Formatting and validation of both modules with the remote backend disabled |
| Container | Dependency consistency, Airflow and dbt commands, DAG loading and the synthetic build inside the release image with networking disabled |

The [test dataset](tests/bronze.sql) includes a failed payment followed by a successful one, an approved refund, a duplicate GPS ping and a five-step app session. The [integration test](tests/test_dbt.py) creates local Parquet files for all 12 sources, including two snapshots of orders and support tickets. It checks that the order contributes 5 after fees, discounts, the refund and allocated shift cost. This catches calculation errors even when every key is unique.

The application checks run from the repository root with Python 3.14 and uv.

```bash
uv sync --locked --group dev
uv run --locked ruff check --select E,F,I --line-length 100 airflow/dags ingestion src tests
uvx --from shandy-sqlfmt==0.32.0 sqlfmt --check dbt/analyses dbt/macros dbt/models
uv run --locked python -m pytest -q
```

### Docker Hub releases

The release job authenticates with the GitHub Actions secrets `DOCKERHUB_USERNAME` and `DOCKERHUB_TOKEN`. After all checks pass, pushes and manual runs at the current tip of `main` publish the tested image to `cdebites-pipeline` under both the full Git commit SHA and `latest`. Pull requests run validation only.

These commands pull the release identified by `COMMIT_SHA` and tag it with the local Compose image name.

```bash
image="$DOCKERHUB_USERNAME/cdebites-pipeline:$COMMIT_SHA"
docker pull "$image"
docker tag "$image" cdebites-pipeline:0.1.0
```

Publishing leaves running services and AWS infrastructure unchanged.

## Key findings

The [bronze source profiles](dbt/analyses/profiling/) capture the December 25, 2026 snapshot before staging and deduplication.

| Dataset | Observed result |
| --- | ---: |
| Orders | 15,500 |
| Order line items | 38,754 |
| Payment records | 17,327 |
| Orders without a delivery timestamp | 19.99% |
| Orders without a promo code | 72.37% |
| App events | 77,490 |
| App events without an order ID | 80% |
| Restaurants | 120 |
| Commission contracts | 240 |

## FinOps and operating costs

DuckDB runs on local compute. AWS costs come from S3 storage, requests and data transfer. Storage includes previous object versions, and backfill traffic depends on the number and size of the partitions read.

## Author

[Temitope Asama](https://github.com/TemitopeAsama) · [CDEBites data pipeline](https://github.com/TemitopeAsama/cdebites-data-pipeline)
