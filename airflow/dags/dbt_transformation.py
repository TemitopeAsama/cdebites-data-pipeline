import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.sdk import dag, task


@dag(
    dag_id="dbt_transformation",
    start_date=datetime(2026, 12, 23, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["cdebites", "transformation"],
)
def dbt_transformation():

    @task
    def transform_and_test():
        project_root = Path(__file__).resolve().parents[2]
        dbt_dir = project_root / "dbt"

        subprocess.run(
            ["dbt", "build", "--profiles-dir", "."],
            cwd=dbt_dir,
            check=True,
        )

    transform_and_test()


dbt_transformation()