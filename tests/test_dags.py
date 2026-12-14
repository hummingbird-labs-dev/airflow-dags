"""Every DAG file must import cleanly and satisfy basic conventions."""
from pathlib import Path

import pytest

pytest.importorskip("airflow")

from airflow.models import DagBag  # noqa: E402

DAGS = Path(__file__).resolve().parents[1] / "dags"


def test_dags_import_without_errors():
    bag = DagBag(dag_folder=str(DAGS), include_examples=False)
    assert not bag.import_errors
    assert bag.dags


def test_dag_conventions():
    bag = DagBag(dag_folder=str(DAGS), include_examples=False)
    for dag_id, dag in bag.dags.items():
        assert dag.catchup is False, dag_id
        assert dag.tags, dag_id
        assert dag.default_args.get("retries", 0) >= 1, dag_id
