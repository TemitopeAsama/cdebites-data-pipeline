# Design decisions

## Why I used Python for extraction

I had three sources and Airflow already handled scheduling and retries. With small Python extractors I could put the Airflow run ID on every row and keep the task logs in one place.

## Why each day gets a complete snapshot

A support agent can approve a refund after the customer receives the order. A second payment attempt can arrive after the first one fails. I wanted to keep the original files and still make the current figures easy to query.

The [snapshot macro](../dbt/macros/latest_snapshot.sql) selects the newest day for each table or sheet. A separate test checks that all ten inputs came from the same run. Within that day, duplicate IDs stay visible to the key tests.

The optional incremental extractor compares each order and payment with yesterday’s copy by ID and update time. Using the current list of IDs accounts for deletions. An edit to an old order still gets picked up when its timestamp changes. A missing previous file triggers a full read.

## Why I kept two dates

A late GPS file has a date in its folder and a time when we actually picked it up. The first becomes `logical_date`, the second becomes `ingested_at`. The original dataset is recorded in `source_system` and `source_object`. The pair `run_id` and `attempt_number` tells me which task attempt wrote the row.

## How the reports count retries

Airflow can upload the same payments file twice. The customer might still have paid on the first try. The [payment fact](../dbt/models/marts/core/fct_payments.sql) keeps the ingestion attempt separate and numbers payments within each order by creation time. Payment ID breaks ties when two records share a timestamp.

## How I split courier pay

Three deliveries on an €8 shift get €2.67, €2.67 and €2.66 in delivery order. This keeps the sum at €8. If a delivery falls outside every recorded shift, its contribution stays unknown. The finance report shows the share of deliveries with an estimate.
