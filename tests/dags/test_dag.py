"""Uji struktur DAG. Airflow tidak berjalan di Windows, jadi uji ini dijalankan di
container (`docker compose run`) atau di CI; di luar itu otomatis dilewati."""

import pytest

pytest.importorskip("airflow")

try:  # Airflow 3.4+
    from airflow.dag_processing.dagbag import DagBag
except ImportError:  # pragma: no cover - Airflow lama
    from airflow.models.dagbag import DagBag

DAG_ID = "harga_pangan_pipeline"
ORDER = [
    "ingest",
    "validate",
    "transform",
    "load",
    "dbt_build",
    "commit_watermark",
    "analyze",
    "check_health",
]


@pytest.fixture(scope="module")
def dag():
    bag = DagBag(dag_folder="dags")
    assert bag.import_errors == {}
    return bag.dags.get(DAG_ID)  # get_dag() butuh database metadata; dags tidak


def test_dag_ada_dan_task_lengkap(dag):
    assert dag is not None
    assert sorted(dag.task_ids) == sorted(ORDER)


def test_urutan_task_berantai(dag):
    for upstream, downstream in zip(ORDER, ORDER[1:]):
        assert downstream in dag.get_task(upstream).downstream_task_ids


def test_retry_dan_callback_di_setiap_task(dag):
    for t in dag.tasks:
        assert t.retries == 1
        assert t.on_failure_callback and t.on_retry_callback


def test_jadwal_dan_konkurensi(dag):
    assert dag.timetable.summary == "0 6 * * 1"
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert dag.params["simulate_failure"] == "none"
