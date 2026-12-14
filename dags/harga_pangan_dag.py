"""Pipeline harga pangan Indonesia (WFP via HDX), dijalankan mingguan.

Urutan: ingest -> validate -> transform -> load -> dbt_build -> commit_watermark ->
analyze -> check_health. Semua task berurutan karena DuckDB hanya menerima satu penulis.

Kegagalan jaringan dicoba ulang (retry 1x); pelanggaran kontrak data dan health check FAIL
langsung gagal tanpa retry karena hasilnya tidak berubah bila diulang.

Parameter saat Trigger DAG:
- max_date: batas tanggal data (YYYY-MM-DD) untuk mensimulasikan backfill bertahap.
- simulate_failure: none, network, bad_rows, atau bad_rows_failfast.
"""

from __future__ import annotations

import os
from datetime import timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param, dag, get_current_context, task
from airflow.timetables.trigger import CronTriggerTimetable

from src.config import SIMULATIONS
from src.monitoring.alerts import (
    on_dag_failure,
    on_dag_success,
    on_task_failure,
    on_task_retry,
)

DEFAULT_ARGS = {
    "owner": "ilham",
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
    "execution_timeout": timedelta(minutes=20),
    "on_failure_callback": on_task_failure,
    "on_retry_callback": on_task_retry,
}


def _params() -> dict:
    """Parameter run, sekaligus menandai metrik dengan run_id Airflow."""
    context = get_current_context()
    os.environ["PIPELINE_RUN_ID"] = context["run_id"]
    return context["params"]


@dag(
    dag_id="harga_pangan_pipeline",
    description="ELT harga pangan WFP: HDX -> Parquet -> DuckDB -> dbt -> analitik (v1.1)",
    # Senin 06.00 WIB. Tanpa start_date dan run_immediately=0: saat DAG di-unpause tidak
    # ada run "susulan" untuk jadwal yang sudah lewat, jadi urutan run manual tetap terkendali.
    schedule=CronTriggerTimetable(
        "0 6 * * 1", timezone="Asia/Jakarta", run_immediately=timedelta(0)
    ),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    on_success_callback=on_dag_success,
    on_failure_callback=on_dag_failure,
    params={
        "max_date": Param(
            None,
            type=["null", "string"],
            description="Batas tanggal data (YYYY-MM-DD); kosongkan untuk data terbaru",
        ),
        "simulate_failure": Param(
            "none", enum=list(SIMULATIONS), description="Skenario simulasi kegagalan"
        ),
    },
    tags=["proyek-akhir", "wfp", "elt"],
    doc_md=__doc__,
)
def harga_pangan_pipeline():
    @task
    def ingest() -> dict:
        from src import pipeline

        p = _params()
        return pipeline.ingest(p["max_date"], p["simulate_failure"])

    @task
    def validate(manifest: dict) -> dict:
        from airflow.sdk.exceptions import AirflowFailException

        from src import pipeline
        from src.validation.validate import DataContractError

        try:
            return pipeline.validate(manifest, _params()["simulate_failure"])
        except DataContractError as exc:
            # Data yang melanggar kontrak tidak membaik bila diulang: gagal tanpa retry.
            raise AirflowFailException(str(exc)) from exc

    @task
    def transform(manifest: dict, validation: dict) -> dict:
        from src import pipeline

        _params()
        return pipeline.transform(manifest, validation)

    @task
    def load(manifest: dict, transformed: dict) -> dict:
        from src import pipeline

        _params()
        return pipeline.load(manifest, transformed)

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command='cd "$PROJECT_DIR" && python -m src.pipeline dbt',
        env={"PIPELINE_RUN_ID": "{{ run_id }}"},
        append_env=True,
    )

    @task
    def commit_watermark(manifest: dict, loaded: dict) -> dict:
        from src import pipeline

        _params()
        return pipeline.commit_watermark(manifest, loaded)

    @task
    def analyze() -> dict:
        from src import pipeline

        _params()
        return pipeline.analyze()

    @task
    def check_health() -> dict:
        from airflow.sdk.exceptions import AirflowFailException

        from src import pipeline

        try:
            report = pipeline.health(_params()["max_date"])
        except pipeline.HealthCheckFailed as exc:
            # Data basi tidak berubah dengan retry; operator perlu memeriksa sumbernya.
            raise AirflowFailException(f"Health check FAIL: {exc}") from exc
        return {"status": report["status"], "checks": report["checks"]}

    manifest = ingest()
    validation = validate(manifest)
    transformed = transform(manifest, validation)
    loaded = load(manifest, transformed)
    watermark = commit_watermark(manifest, loaded)
    loaded >> dbt_build >> watermark
    watermark >> analyze() >> check_health()


harga_pangan_pipeline()
