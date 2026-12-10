"""DAG integrity: imports cleanly and has the intended dependency structure."""

from pathlib import Path

import pytest

pytest.importorskip("airflow.sdk")  # a real Airflow 3 install, not just a folder named airflow

DAGS = Path(__file__).resolve().parents[2] / "dags"


@pytest.fixture(scope="module")
def dag():
    try:
        from airflow.dag_processing.dagbag import DagBag  # Airflow 3
    except ImportError:  # Airflow 2
        from airflow.models import DagBag

    bag = DagBag(dag_folder=str(DAGS))
    assert not bag.import_errors, bag.import_errors
    return bag.dags["vct_pipeline"]  # in-memory: no metadata database needed


def test_dag_shape(dag) -> None:
    assert dag is not None
    assert dag.max_active_runs == 1
    assert not dag.catchup
    assert {t.task_id for t in dag.tasks} == {
        "detect_changes",
        "list_seasons",
        "ingest_season",
        "ingest_reference",
        "bronze_quality_gate",
        "dbt_build",
        "dbt_source_freshness",
        "dq_report",
        "quality_allows_publish",
        "publish_gold",
    }


def test_quality_gates_guard_the_build_and_publish(dag) -> None:
    def upstream(task_id: str) -> set[str]:
        return dag.get_task(task_id).upstream_task_ids

    assert upstream("dbt_build") == {"bronze_quality_gate"}
    assert upstream("bronze_quality_gate") == {"ingest_season", "ingest_reference"}
    assert "quality_allows_publish" in upstream("publish_gold")
    assert dag.get_task("dq_report").trigger_rule == "all_done"  # the report runs even after a failure
