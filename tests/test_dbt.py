"""Follow a sample order from the source files to the published reports."""

import json
import shutil
import subprocess
from pathlib import Path

import duckdb
import yaml

from cdebites_data_pipeline import publish

ROOT = Path(__file__).resolve().parents[1]


def test_dbt_build(tmp_path):
    project = tmp_path / "dbt"
    project.mkdir()
    for folder in ("models", "macros", "analyses", "tests", "seeds", "snapshots"):
        src = ROOT / "dbt" / folder
        if src.exists():
            shutil.copytree(src, project / folder)
    shutil.copy(ROOT / "dbt/dbt_project.yml", project)
    (project / "profiles.yml").write_text(
        "cdebites:\n  target: ci\n  outputs:\n    ci:\n"
        "      type: duckdb\n      path: ci.duckdb\n      threads: 2\n"
    )

    with duckdb.connect() as db:
        db.execute((ROOT / "tests/bronze.sql").read_text())
        for path in (project / "models/staging").glob("*/*sources.yml"):
            text = path.read_text()
            for source in yaml.safe_load(text)["sources"]:
                for table in source["tables"]:
                    name = table["name"]
                    directory = project / "bronze" / source["name"] / name
                    directory.mkdir(parents=True)
                    dates = ["2026-10-01"]
                    if source["name"] != "s3_telemetry":
                        dates.append("2026-09-30")
                    for day in dates:
                        rows = db.table(name).project(
                            f"*, date '{day}' as logical_date, now() as ingested_at, "
                            f"'ci' as run_id, '{source['name']}' as source_system, "
                            f"'{name}' as source_object, 2 as attempt_number"
                        )
                        rows.write_parquet(str(directory / f"{day}.parquet"))

    output = tmp_path / "published"
    env = {"TZ": "Africa/Lagos", "CDE_BRONZE_ROOT": str(project / "bronze")}
    published = publish(project, output, env=env)
    results = json.loads((output / "run_results.json").read_text())["results"]
    assert all(r["status"] in {"pass", "success"} for r in results)
    assert any(r["unique_id"].startswith("test.") for r in results)
    with duckdb.connect(str(published), read_only=True) as db:
        db.execute("SET TimeZone = 'UTC'")
        assert db.execute(
            "select payment_attempt_number, ingestion_attempt_number, is_retry "
            "from fct_payments order by payment_id"
        ).fetchall() == [(1, 2, False), (2, 2, True)]
        for model in ("stg_orders", "stg_support_refunds_disputes"):
            assert db.execute(
                f"select cast(logical_date as varchar) from {model}"
            ).fetchall() == [("2026-10-01",)]
        # 20 commission + 5 delivery - 10 discount - 2 refund - 8 base shift cost.
        assert db.execute(
            "select payment_attempt_count, campaign_promo_id, estimated_contribution_profit "
            "from fct_orders"
        ).fetchall() == [(2, "m", 5)]
        assert db.execute(
            "select total_attempts, successful_payment_amount from mart_payment_performance"
        ).fetchall() == [(2, 95)]
        assert db.execute(
            "select total_sessions, complete_sessions, avg_session_minutes "
            "from mart_app_journey_performance"
        ).fetchall() == [(2, 1, 4)]
        assert db.execute(
            "select total_pings, avg_latency_seconds from mart_courier_telemetry_performance"
        ).fetchall() == [(1, 2)]

    orders = project / "bronze/supabase/orders"
    with duckdb.connect() as db:
        for i in range(2):
            db.read_parquet(str(orders / "2026-10-01.parquet")).project(
                f"* replace ('extra{i}' as order_id)"
            ).write_parquet(str(orders / f"extra{i}.parquet"))
    publish(project, output, env=env)
    with duckdb.connect(str(published), read_only=True) as db:
        assert db.sql(
            "select total_allocated_cost, unallocated_base_cost from fct_courier_shifts"
        ).fetchall() == [(8, 0)]
        assert db.execute("select count(*) from fct_orders").fetchone() == (3,)

    # Only orders arrived today. The last complete report should stay online.
    with duckdb.connect() as db:
        db.read_parquet(str(orders / "2026-10-01.parquet")).project(
            "* replace(date '2026-10-02' as logical_date)"
        ).write_parquet(str(orders / "partial.parquet"))
    try:
        publish(project, output, env=env, stdout=subprocess.PIPE)
    except subprocess.CalledProcessError as exc:
        assert exc.returncode == 1
        assert b"consistent_snapshots" in exc.stdout and b"ERROR=1" in exc.stdout, (
            exc.stdout
        )
    else:
        raise AssertionError("Mixed snapshots were published")
    with duckdb.connect(str(published), read_only=True) as db:
        assert db.execute("select count(*) from fct_orders").fetchone() == (3,)


if __name__ == "__main__":
    from tempfile import TemporaryDirectory

    with TemporaryDirectory() as workspace:
        test_dbt_build(Path(workspace))
