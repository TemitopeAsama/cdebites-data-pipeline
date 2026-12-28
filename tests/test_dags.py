"""Validate the DAG factories without triggering external work."""

import runpy
from pathlib import Path

DAGS = Path(__file__).resolve().parents[1] / "airflow/dags"


def test_pipeline():
    dags = {}
    for file, factory in [
        ("bronze_ingestion", "bronze_ingestion"),
        ("telemetry_backfill", "s3_telemetry_ingestion"),
        ("dbt_transformation", "dbt_transformation"),
        ("orchestrator", "pipeline_orchestrator"),
    ]:
        dag = runpy.run_path(str(DAGS / f"{file}.py"))[factory]()
        dag.validate()
        dags[dag.dag_id] = dag

    assert len(dags["bronze_ingestion"].tasks) == 10
    assert len(dags["telemetry_backfill"].tasks) == 62
    assert len(dags["dbt_transformation"].tasks) == 1
    pipeline = dags["pipeline_orchestrator"]
    load = pipeline.get_task("trigger_ingestion")
    build = pipeline.get_task("trigger_transformation")
    assert load.downstream_task_ids == {build.task_id}
    assert load.trigger_dag_id == "bronze_ingestion"
    assert build.trigger_dag_id == "dbt_transformation"
    assert load.wait_for_completion and build.wait_for_completion


if __name__ == "__main__":
    test_pipeline()
