"""DAG integrity tests: every DAG imports cleanly, is acyclic, and has tags + owner."""

from __future__ import annotations

import os
from pathlib import Path

import pytest
from airflow.dag_processing.dagbag import DagBag
from airflow.utils.dag_cycle_tester import check_cycle

DAGS_FOLDER = Path(os.environ.get("AIRFLOW__CORE__DAGS_FOLDER", "/opt/airflow/dags"))
DEFAULT_OWNER = "airflow"


# Example DAGs are excluded via AIRFLOW__CORE__LOAD_EXAMPLES=false (docker-compose).
@pytest.fixture(scope="session")
def dag_bag() -> DagBag:
    return DagBag(dag_folder=str(DAGS_FOLDER))


def test_dags_folder_has_dags(dag_bag: DagBag) -> None:
    assert dag_bag.dags, f"No DAGs found in {DAGS_FOLDER}"


def test_no_import_errors(dag_bag: DagBag) -> None:
    assert not dag_bag.import_errors, f"DAG import errors: {dag_bag.import_errors}"


def _dag_ids() -> list[str]:
    return sorted(DagBag(dag_folder=str(DAGS_FOLDER)).dag_ids)


@pytest.mark.parametrize("dag_id", _dag_ids())
def test_dag_has_no_cycles(dag_bag: DagBag, dag_id: str) -> None:
    check_cycle(dag_bag.dags[dag_id])


@pytest.mark.parametrize("dag_id", _dag_ids())
def test_dag_has_tags(dag_bag: DagBag, dag_id: str) -> None:
    assert dag_bag.dags[dag_id].tags, f"{dag_id} has no tags"


@pytest.mark.parametrize("dag_id", _dag_ids())
def test_every_task_has_explicit_owner(dag_bag: DagBag, dag_id: str) -> None:
    dag = dag_bag.dags[dag_id]
    missing = [t.task_id for t in dag.tasks if not t.owner or t.owner == DEFAULT_OWNER]
    assert not missing, f"{dag_id}: tasks without explicit owner: {missing}"
