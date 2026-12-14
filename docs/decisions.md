# Decision Log

## Decision 1: I chose Python over Airbyte for the following reasons:

**Decision:** Extraction is done with custom Python, run as Airflow tasks.

**Reasons:**

- Metadata Control: Python lets me define my own audit columns including the Airflow run ID. 
- Scale of the problem: There are only three sources which I think Python can ingest successfully. With more sources, Airbyte could be more suited. Here, it is an overkill.
- Single source of truth: Airbyte packs its own scheduler and logs thus creating a second source of truth and failure. Python taks keep retries, schedules and logs in Airflow alone.
- Lower overhead: Airbyte also packs its own extra containers, credentials and IAM. It is also RAM-expensive to run locally. Just nah.

Growth path: Considering scale, as CDEBites grows and has more SaaS sources, Python could then be substituted for Airbyte to handle extraction.

## Decision 2: Audit metadata on every raw row

| Column | Purpose |
|---|---|
| `ingested_at` | When the row landed in the raw layer (UTC) |
| `run_id` | The pipeline run that wrote it (the Airflow run ID) |
| `source_system` | Where it came from: `supabase`, `s3_events`, `google_sheets` |
| `source_object` | The specific table, file path or sheet tab |
| `logical_date` | The day of data the run was meant to cover, which differs from when it ran and matters for late-arriving data |
| `attempt_number` | Which retry produced the row |

## Decision 3: Ingestion strategy per source

Choices were made using the checklist **F**ast **S**ystems **C**apture **D**ata **C**heaply (Freshness, Size, Change visibility, Deletes and history, Cost).

| Source | Behavior | Strategy |
|---|---|---|
| Supabase (OLTP) | Large tables (orders, payments) that change after creation; `created_at`/`updated_at` available; deletes and history matter | Daily incremental load using a watermark; small dimension tables fully reloaded |
| S3 partitions (events, GPS) | Append-only and very large; partitioned by day; late partitions possible | Process by daily partition; deletes not needed; storage cost monitored |
| Google Sheets | Small, edited manually (possibly at end of day); no row-level change tracking; history needed | Full load each run, keeping daily snapshots to detect changes |

Overall Strategy: Daily freshness / daily batch with incremental loads.

## Decision 4: Handling updates, deletes and history

**Ingestion (raw layer):**
- Pull changed rows using a watermark + a lookback window to catch late changes.
- Periodic ID reconciliation (compare source IDs with the warehouse) detects hard deletes. To check: whether Supabase soft-deletes or hard-deletes.

S3 files timestamps are only seconds away from one another so they are not a reliable watermark. A reliable watermark would be the folder date + timestamp