"""Build a consistent DuckDB release without modifying the database readers use."""

import argparse
import fcntl
import json
import os
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

import yaml


def publish(project: Path, destination: Path, *, env=None, stdout=None) -> Path:
    project = project.resolve()
    destination = destination.resolve()
    destination.mkdir(parents=True, exist_ok=True)
    published = destination / "reports.duckdb"
    with (
        (destination / ".publish.lock").open("a") as lock,
        TemporaryDirectory(dir=destination) as temp,
    ):
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        work = Path(temp)
        candidate = work / published.name
        profiles = yaml.safe_load((project / "profiles.yml").read_text())
        profile = profiles["cdebites"]
        target = profile["target"]
        output = profile["outputs"][target]
        if output["type"] != "duckdb":
            raise ValueError("Publication requires a DuckDB profile")
        output["path"] = str(candidate)
        output.setdefault("settings", {})["TimeZone"] = "UTC"
        (work / "profiles.yml").write_text(yaml.safe_dump(profiles))
        cli = Path(sys.executable).with_name("dbt")
        subprocess.run(
            [
                str(cli) if cli.exists() else "dbt",
                "build",
                "--target",
                target,
                "--profiles-dir",
                str(work),
                "--target-path",
                str(work / "target"),
                "--log-path",
                str(work / "logs"),
                "--no-use-colors",
            ],
            cwd=project,
            check=True,
            stdout=stdout,
            timeout=3600,
            env={
                **os.environ,
                **(env or {}),
                "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
            },
        )
        results = json.loads((work / "target/run_results.json").read_text())["results"]
        if not any(r["unique_id"].startswith("test.") for r in results) or any(
            r["status"] not in {"success", "pass", "warn"} for r in results
        ):
            raise RuntimeError("Incomplete dbt build")
        if (
            candidate.with_suffix(".duckdb.wal").exists()
            or published.with_suffix(".duckdb.wal").exists()
        ):
            raise RuntimeError("DuckDB has an outstanding write-ahead log")
        candidate.replace(published)
        (work / "target/run_results.json").replace(destination / "run_results.json")
    return published


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", type=Path, default=Path("dbt"))
    parser.add_argument("--destination", type=Path, default=Path("published"))
    args = parser.parse_args()
    print(publish(args.project, args.destination))
