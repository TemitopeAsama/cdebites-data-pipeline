# How a run reaches the reports

[![CDEBites data flow](diagrams/architecture.png)](diagrams/architecture.svg)

At 02:00 UTC the [orchestrator](../airflow/dags/orchestrator.py) starts ingestion. Up to three tasks run at once. Each task writes a Parquet file to S3 and records its row count, byte size and run ID in a JSON manifest.

The [backfill](../airflow/dags/telemetry_backfill.py) handles a different kind of date. A GPS file from October 1 belongs to October 1 even if we load it in December. The backfill takes a start and end date, both inclusive. The daily DAG can also collect the previous day’s telemetry.

## What readers see during a build

The scheduler runs [the publisher](../src/cdebites_data_pipeline/__init__.py) after ingestion succeeds. It builds the tables in a temporary DuckDB file beside the published one. The [snapshot check](../dbt/tests/consistent_snapshots.sql) compares the run ID and logical date across the ten daily sources.

If one sheet is still on yesterday’s snapshot, the build fails and readers keep the previous reports. After a successful build, the publisher replaces `published/reports.duckdb` in one filesystem operation. New connections open the new release.

PostgreSQL stores Airflow’s task history. DuckDB holds the analytical tables. S3 retains the source files and their earlier versions.
