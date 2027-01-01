# CDEBites data platform

I built this pipeline to work out how much CDEBites keeps from each order after discounts, refunds and courier pay. The order and payment records live in Supabase, but the restaurant’s commission rate, the courier’s pay and any refunds are in separate Google Sheets. The app events and GPS records live in S3.

[Architecture](#architecture) · [Run locally](#run-locally) · [Reports](#department-reports) · [Schema](#core-schema) · [Project structure](#project-structure) · [CI/CD](#continuous-integration-and-delivery)

## What’s left of a €95 order?

In the [sample data](tests/bronze.sql), a customer orders two lunches for €100. A promo takes €10 off and delivery adds €5. The first card payment fails. The second goes through for **€95**.

Both attempts belong in the payment report. Only one brought in money. And most of that €95 belongs to the restaurant.

| How the platform’s share adds up | Amount |
| --- | ---: |
| Restaurant commission (20% of €100) | €20 |
| Delivery fee | +€5 |
| Promo discount | −€10 |
| Approved refund for a late delivery | −€2 |
| Courier’s base pay for the one-hour shift | −€8 |
| **Estimated contribution** | **€5** |

This was the courier’s only delivery that hour. When a shift covers several deliveries, the [cost model](dbt/models/intermediate/int_orders_delivery_costs.sql) splits the base pay evenly between them. If there’s no matching shift, the estimate stays blank. The daily finance report shows how many orders went into the total.

The [integration test](tests/test_dbt.py) follows this order through the pipeline and checks that two payment attempts produced €95 in collections and €5 in estimated contribution.

## Architecture

<a href="docs/diagrams/architecture.png">
  <img src="docs/diagrams/architecture.png" width="100%" alt="Daily Supabase and Google Sheets snapshots and a manual telemetry backfill feed S3 Parquet files. dbt and DuckDB build ten reports.">
</a>

At 02:00 UTC each day, [Airflow](airflow/dags/orchestrator.py) starts ten Python tasks, one for each Supabase table and Google Sheet. Once the [ingestion DAG](airflow/dags/bronze_ingestion.py) succeeds, Airflow runs [`dbt build`](airflow/dags/dbt_transformation.py). DuckDB reads the Parquet files directly from S3 and runs the SQL for all 46 models.

The [telemetry backfill](airflow/dags/telemetry_backfill.py) takes an inclusive date range. It defaults to October 2026, with one task per day for each dataset. Setting `CDE_DAILY_TELEMETRY=true` adds yesterday’s events and GPS pings to the morning run.

| Source | What gets loaded |
| --- | --- |
| [Supabase](ingestion/extraction/supabase_extractor.py) | Full snapshots of `orders`, `order_items`, `payments`, `users`, `restaurants` and `couriers` |
| [Google Sheets](ingestion/extraction/gsheets_extractor.py) | Refunds and disputes, commission contracts, promotions and courier shifts |
| [Amazon S3](ingestion/extraction/s3_extractor.py) | Daily Parquet partitions for `app_events` and `driver_gps_pings` |

<details>
<summary>How a batch lands in S3</summary>

I used [Python extractors](docs/decisions.md) so Airflow could handle scheduling, logs and retries in one place. The extractors use psycopg, gspread and boto3. A [shared function](ingestion/extraction/ingest.py) adds six audit fields and writes the batch as Parquet with pandas and PyArrow.

For example, a GPS file from October 1 still lands under `year=2026/month=10/day=01/` if it arrives on October 3. The row carries both dates. `logical_date` records October 1 and `ingested_at` records the October 3 load in UTC.

`source_system` and `source_object` identify the input. `run_id` and `attempt_number` identify the Airflow run and retry. Each retry writes to the same S3 key. A JSON file under `manifests/` records the row count, file size and elapsed time. Bucket versioning keeps the previous file.

</details>

## What turned up in the data

The [December 25, 2026 source profiles](dbt/analyses/profiling/) contained **15,500 orders, 38,754 line items and 17,327 payment records**. Those counts explain a lot of the SQL in this project.

Take an order with three items and two payment attempts. Joining both tables directly to the order gives six rows. Summing the order total across those rows counts the same sale six times. I [grouped the items](dbt/models/intermediate/int_order_items_aggregated.sql) and [payments](dbt/models/intermediate/int_payments_aggregated.sql) by order separately, then joined the results. The original rows are still available in the [core tables](#core-schema).

- **Contracts change.** There were 240 commission contracts for 120 restaurants. The [commission model](dbt/models/intermediate/int_orders_commissions.sql) matches each order to the agreement in effect when the customer placed it.
- **Most app events had no order ID.** That was true for 80% of the 77,490 events. The [session model](dbt/models/intermediate/int_app_sessions.sql) uses the session ID to connect an app open, a restaurant visit and the rest of the steps through checkout.
- **A GPS ping can arrive twice.** In the sample order, the same ping arrives after two seconds and again after seven. [GPS staging](dbt/models/staging/s3_telemetry/stg_driver_gps_pings.sql) keeps the first arrival, so the courier report records one ping with two seconds of latency.

The [profiling notebooks](notebooks/) also cover missing fields. In that snapshot, 19.99% of orders had no delivery timestamp and 72.37% had no promo code.

## Run locally

### Try the sample order

With Git, Python 3.14 and uv installed, the sample runs locally without Docker or cloud credentials.

```bash
git clone https://github.com/TemitopeAsama/cdebites-data-pipeline.git
cd cdebites-data-pipeline
uv sync --locked --group dev
uv run --locked python -m pytest tests/test_dbt.py -q
```

The test writes temporary Parquet files for all 12 sources, builds the dbt tables in DuckDB and checks the reports. It also verifies that [snapshot selection](dbt/macros/latest_snapshot.sql) uses the same run for all ten daily snapshots. A partial third load checks that a failed build leaves the last report intact.

<details>
<summary>Check the S3 path for a single order without uploading anything</summary>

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

The example prints the key for the October 1 batch.

```text
bronze/supabase/orders/year=2026/month=10/day=01/part-000.parquet
```

</details>

### Run with your own data

If the bronze files are already in S3, the [DuckDB profile](#configure-duckdb) and [dbt commands](#build-locally-with-dbt) are enough to query them. A full run also needs access to the source systems. Airflow runs in Docker Compose, or the [standalone Python script](#run-ingestion-without-airflow) can load the same data.

### Connect the sources

[Terraform bootstrap](terraform/bootstrap/) creates the S3 bucket for Terraform state. The [infrastructure module](terraform/infra/) creates the encrypted, versioned data bucket in `eu-central-1`. DuckDB runs locally, so AWS charges come from S3 storage, requests and data transfer.

The [environment template](.env.example) lists the settings for a full run. From the repository root, copy it to `.env`.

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

By default, each run takes full snapshots. With `CDE_INCREMENTAL=true`, the extractor compares each order and payment ID and its `updated_at` value with yesterday’s Parquet file. It fetches new and changed rows from Supabase, drops deleted IDs and writes a complete snapshot. This mode needs read access to the previous snapshot and an `updated_at` value that changes with every edit.

The Supabase account reads the six tables in `cde_capstone_project`. The Google service account needs viewer access to all four spreadsheets. Compose mounts the key from its absolute host path at `/opt/airflow/secrets/google.json`.

The AWS profiles live in `~/.aws/`. The source profile reads the folders under `S3_SOURCE_PREFIX`, the parent of `app_events/` and `driver_gps_pings/`. The destination profile writes to `S3_RAW_BUCKET`.

This generates the shared Airflow secret if the entry is missing from `.env`.

```bash
grep -q '^AIRFLOW_JWT_SECRET=' .env || printf '\nAIRFLOW_JWT_SECRET=%s\n' "$(openssl rand -hex 32)" >> .env
```

### Configure DuckDB

The [dbt sources](dbt/models/staging/) default to `s3://cdebites-raw/bronze/`. Airflow reads `S3_RAW_BUCKET` from the environment. The local dbt CLI reads the same variable when exported in the shell. In `dbt/profiles.yml`, `your-reader-profile` is the name of the AWS profile that can list and read those files.

```yaml
cdebites:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: cdebites.duckdb
      threads: 1
      settings:
        TimeZone: UTC
      extensions: [httpfs, aws]
      secrets:
        - type: s3
          provider: credential_chain
          chain: config
          profile: your-reader-profile
          region: eu-central-1
```

### Start Airflow with Docker Compose

The [root Dockerfile](Dockerfile) packages Airflow 3.4.1, the extractors and dbt. [Compose](airflow/docker-compose.yaml) starts the Airflow services and a PostgreSQL 16 database for task state and run history.

```bash
docker build -t cdebites-pipeline:0.1.0 .
docker compose --env-file .env -f airflow/docker-compose.yaml config --quiet
docker compose --env-file .env -f airflow/docker-compose.yaml up -d --wait postgres
docker compose --env-file .env -f airflow/docker-compose.yaml run --rm airflow-init
docker compose --env-file .env -f airflow/docker-compose.yaml up -d \
  airflow-apiserver airflow-scheduler airflow-dag-processor airflow-triggerer
docker compose --env-file .env -f airflow/docker-compose.yaml ps
```

The scheduler reads the source credentials and mounts `dbt/profiles.yml` read-only. With an Airflow email backend configured, `CDE_ALERT_EMAIL` receives task failures after the last retry.

The [Airflow UI](http://127.0.0.1:8080) starts with the DAGs paused.

1. For the first load, unpause and trigger `telemetry_backfill`. Wait for both October datasets to finish loading.
2. Unpause `bronze_ingestion` and `dbt_transformation`.
3. Unpause `pipeline_orchestrator` for the daily schedule, or trigger it manually to run now.

Task logs live in `airflow/logs/`. To stop the services and keep the PostgreSQL volume, run `docker compose --env-file .env -f airflow/docker-compose.yaml down`.

### Run ingestion without Airflow

The [standalone runner](ingestion/run_ingestion.py) loads the tables, spreadsheets and October telemetry into S3 in one run.

```bash
PYTHONPATH=. uv run python ingestion/run_ingestion.py
```

### Build locally with dbt

Airflow builds a new database in a temporary directory. Once the tests pass, the new file replaces `published/reports.duckdb`. The same release runs locally with `uv run cdebites-data-pipeline` from the repository root.

For development, these commands build a separate `dbt/cdebites.duckdb` and show five orders.

```bash
cd dbt
uv run dbt debug --profiles-dir .
uv run dbt build --profiles-dir .
uv run dbt show --profiles-dir . --select fct_orders --limit 5
```

From the same `dbt/` directory, preview the daily finance report or rerun the tests on the existing tables.

```bash
uv run dbt show --profiles-dir . --select mart_daily_financial_performance --limit 5
```

```bash
uv run dbt test --profiles-dir .
```

## Department reports

The [daily finance report](dbt/models/marts/finance/mart_daily_financial_performance.sql) groups orders by the day they were placed. If a customer opens a ticket on Tuesday for Monday’s order, the ticket counts towards Tuesday’s support activity. Once approved, the refund reduces Monday’s estimated contribution.

| Finance | One row per | Measures |
| --- | --- | --- |
| [Daily financial performance](dbt/models/marts/finance/mart_daily_financial_performance.sql) | Order placement date | Delivered merchandise value, commission, discounts, approved refunds and contribution coverage |
| [Restaurant profitability](dbt/models/marts/finance/mart_restaurant_profitability.sql) | Restaurant | Platform revenue, allocated delivery cost and contribution on covered orders |
| [Payment performance](dbt/models/marts/finance/mart_payment_performance.sql) | Payment date, method and currency | Attempts, distinct orders, success rate and successful collections |

| Marketing | One row per | Measures |
| --- | --- | --- |
| [Campaign performance](dbt/models/marts/marketing/mart_campaign_performance.sql) | Campaign promotion | Redemptions, minimum subtotal violations, out-of-period use and delivery completion |
| [Customer performance](dbt/models/marts/marketing/mart_customer_performance.sql) | Customer | Delivered spend, promotional order share and repeat purchases |
| [App journey](dbt/models/marts/marketing/mart_app_journey_performance.sql) | Session start date | Sessions reaching each step, event completeness and average step durations |

| Operations | One row per | Measures |
| --- | --- | --- |
| [Daily order performance](dbt/models/marts/operations/mart_daily_order_performance.sql) | Order placement date | Completion, cancellations, outstanding orders and median delivery time |
| [Restaurant performance](dbt/models/marts/operations/mart_restaurant_performance.sql) | Restaurant | Actual preparation time compared with the restaurant reference |
| [Courier performance](dbt/models/marts/operations/mart_courier_performance.sql) | Courier | Assigned orders, shift coverage, deliveries per hour and unallocated costs |
| [Courier telemetry](dbt/models/marts/operations/mart_courier_telemetry_performance.sql) | Courier | Ping latency, accuracy, tracking duration and GPS delivery confirmations |

<details>
<summary>SQL for daily contribution and shift coverage</summary>

If 80 out of 100 deliveries have a cost estimate, `profit_coverage_pct` is 80%. The report’s `covered_contribution_profit` sums those 80 estimates. The [profitability model](dbt/models/intermediate/int_orders_profitability.sql) uses approved refunds and base shift pay, excluding pending refunds and peak bonuses.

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

</details>

## Core schema

The [core models](dbt/models/marts/core/) contain seven facts and six dimensions. Each fact has its own definition of a row and its own timestamp.

| Model | One row per | Date and time refer to | Measures and attributes |
| --- | --- | --- | --- |
| [`fct_orders`](dbt/models/marts/core/fct_orders.sql) | Order | Placement | Delivery time, discounts and estimated contribution |
| [`fct_order_items`](dbt/models/marts/core/fct_order_items.sql) | Order line | Parent order placement | Recorded line total versus quantity × unit price |
| [`fct_payments`](dbt/models/marts/core/fct_payments.sql) | Payment attempt | Payment creation | Successful collections, failures and retries |
| [`fct_refunds`](dbt/models/marts/core/fct_refunds.sql) | Support ticket | Ticket creation | Approved versus pending amounts and tickets without a matching order |
| [`fct_courier_shifts`](dbt/models/marts/core/fct_courier_shifts.sql) | Courier shift | Shift start | Deliveries per hour and unallocated base cost |
| [`fct_app_sessions`](dbt/models/marts/core/fct_app_sessions.sql) | App session | First session event | Missing steps, event sequence and time to checkout |
| [`fct_driver_gps_pings`](dbt/models/marts/core/fct_driver_gps_pings.sql) | Deduplicated GPS ping | Device timestamp | Reception latency, courier assignment and delivery status |

`dim_date` covers 2026–2030 with integer YYYYMMDD keys. `dim_time` covers all 1,440 minutes with integer HHMM keys.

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
    FCT_ORDERS |o--o{ FCT_APP_SESSIONS : "linked sessions"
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

## Project structure

<details>
<summary>Repository tree</summary>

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
│   └── docker-compose.yaml           Airflow services and PostgreSQL
├── ingestion/
│   ├── common/                       Settings, audit fields and S3 storage
│   ├── extraction/                   Source readers and Parquet ingestion
│   ├── sources.py                     Source list and date ranges
│   └── run_ingestion.py              Standalone ingestion runner
├── dbt/
│   ├── analyses/profiling/           20 source profiling queries
│   ├── ci/profiles.yml               DuckDB profile for synthetic data
│   ├── dbt_project.yml               Model and project configuration
│   ├── macros/                       Snapshot selection and profiling
│   ├── tests/                        Snapshot, shift cost and campaign checks
│   └── models/
│       ├── staging/                  12 staging tables and source definitions
│       ├── intermediate/             11 order, shift, session and tracking tables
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

</details>

## Continuous integration and delivery

[GitHub Actions](.github/workflows/ci-cd.yml) runs on pull requests and pushes to `main`, and on manual triggers. It checks formatting, ingestion, DAG dependencies and the dbt build. Terraform validation runs with the remote backend disabled. Once both jobs pass, CI builds the Docker image and runs the sample pipeline inside it with networking disabled.

<details>
<summary>Local checks and dbt test counts</summary>

```bash
uv sync --locked --group dev
uv run --locked ruff check --select E,F,I --line-length 100 airflow/dags ingestion src tests
uvx --from shandy-sqlfmt==0.32.0 sqlfmt --check dbt/analyses dbt/macros dbt/models dbt/tests
uv run --locked python -m pytest -q
```

dbt runs **206 data tests**. Three [SQL tests](dbt/tests/) cover batch consistency, overlapping campaigns and shift costs. The other 203 cover [staging](dbt/models/staging/_staging.yml) (65), [intermediate](dbt/models/intermediate/_intermediate.yml) (25), [core](dbt/models/marts/core/_core.yml) (80), [finance](dbt/models/marts/finance/_finance.yml) (10), [marketing](dbt/models/marts/marketing/_marketing.yml) (11) and [operations](dbt/models/marts/operations/_operations.yml) (12).

The [pre-commit hook](.githooks/pre-commit) checks staged SQL files with sqlfmt when `core.hooksPath` is set to `.githooks`.

</details>

### Docker Hub releases

After a successful push or manual run on the latest commit on `main`, the workflow publishes `cdebites-pipeline` with two tags, `latest` and the full commit SHA. The job uses the `DOCKERHUB_USERNAME` and `DOCKERHUB_TOKEN` GitHub Actions secrets. Pull requests only run checks.

To run a published image with Compose, set `DOCKERHUB_USERNAME` and `COMMIT_SHA` in the shell and tag the image with the name Compose expects.

```bash
image="$DOCKERHUB_USERNAME/cdebites-pipeline:$COMMIT_SHA"
docker pull "$image"
docker tag "$image" cdebites-pipeline:0.1.0
```

## Author

[Temitope Asama](https://github.com/TemitopeAsama)
