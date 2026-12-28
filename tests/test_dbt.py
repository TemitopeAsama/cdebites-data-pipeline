"""Build the real dbt project with temporary, synthetic bronze files."""

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import duckdb
import yaml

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
            assert "s3://cdebites-raw/bronze/" in text
            path.write_text(
                text.replace("s3://cdebites-raw/bronze/", f"{project}/bronze/")
            )
            for source in yaml.safe_load(text)["sources"]:
                for table in source["tables"]:
                    name = table["name"]
                    directory = project / "bronze" / source["name"] / name
                    directory.mkdir(parents=True)
                    dates = ["2026-10-01"]
                    if name in {"orders", "support_refunds_disputes"}:
                        dates.append("2026-09-30")
                    for day in dates:
                        rows = db.table(name).project(
                            f"*, date '{day}' as logical_date, now() as ingested_at, "
                            f"'ci' as run_id, '{source['name']}' as source_system, "
                            f"'{name}' as source_object, 1 as attempt_number"
                        )
                        rows.write_parquet(str(directory / f"{day}.parquet"))

    cli = Path(sys.executable).with_name("dbt")
    subprocess.run(
        [
            str(cli) if cli.exists() else "dbt",
            "build",
            "--profiles-dir",
            ".",
            "--no-use-colors",
        ],
        cwd=project,
        check=True,
        timeout=300,
        env={**os.environ, "DBT_SEND_ANONYMOUS_USAGE_STATS": "false", "TZ": "UTC"},
    )
    results = json.loads((project / "target/run_results.json").read_text())["results"]
    assert all(r["status"] in {"pass", "success"} for r in results)
    assert any(r["unique_id"].startswith("test.") for r in results)
    with duckdb.connect(str(project / "ci.duckdb"), read_only=True) as db:
        db.execute("SET TimeZone = 'UTC'")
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
            "select complete_sessions, avg_session_minutes from mart_app_journey_performance"
        ).fetchall() == [(1, 4)]
        assert db.execute(
            "select total_pings, avg_latency_seconds from mart_courier_telemetry_performance"
        ).fetchall() == [(1, 2)]


if __name__ == "__main__":
    from tempfile import TemporaryDirectory

    with TemporaryDirectory() as workspace:
        test_dbt_build(Path(workspace))
