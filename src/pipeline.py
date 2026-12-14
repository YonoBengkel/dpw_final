"""Langkah pipeline end-to-end, dipakai bersama oleh DAG Airflow dan CLI.

Contoh CLI (dari root repo):
    python -m src.pipeline run --max-date 2026-06-30
    python -m src.pipeline run --source-file data/sample/wfp_food_prices_idn_sample.csv \
        --markets-file data/sample/wfp_markets_idn_sample.csv --no-analytics
    python -m src.pipeline health
    python -m src.pipeline dbt
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import subprocess
from datetime import date

from src import config
from src.ingestion.hdx import IntegrityError
from src.ingestion.http_client import SourceUnavailableError
from src.ingestion.ingest import run_ingestion
from src.ingestion.state import load_state, save_state
from src.modeling.load import load_batch
from src.monitoring.health import check_health
from src.monitoring.metrics import timed
from src.transformation.clean import TransformError, transform_batch
from src.validation.validate import DataContractError, validate_batch

log = logging.getLogger("pipeline")
SIMULATIONS = config.SIMULATIONS


class HealthCheckFailed(RuntimeError):
    """Health check berstatus FAIL (misalnya data sudah terlalu lama tidak diperbarui)."""


class DbtBuildFailed(RuntimeError):
    """`dbt build` selesai dengan exit code bukan 0 (model atau test gagal)."""


# Kegagalan yang sudah dikenali: CLI cukup mencetak satu baris error, tanpa traceback.
PIPELINE_ERRORS = (
    SourceUnavailableError,
    IntegrityError,
    DataContractError,
    TransformError,
    DbtBuildFailed,
    HealthCheckFailed,
)


def _parse_date(value: str | None) -> date | None:
    return date.fromisoformat(value) if value else None


def ingest(
    max_date: str | None = None,
    simulate: str = "none",
    source_file: str | None = None,
    markets_file: str | None = None,
) -> dict:
    if simulate not in SIMULATIONS:
        raise ValueError(f"simulate harus salah satu dari {SIMULATIONS}")
    base_url = config.UNREACHABLE_BASE_URL if simulate == "network" else config.HDX_BASE_URL
    with timed("ingest") as m:
        manifest = run_ingestion(
            base_url=base_url,
            source_file=source_file,
            markets_file=markets_file,
            max_date=_parse_date(max_date),
        )
        m.update(rows=manifest["rows_batch"], batch_id=manifest["batch_id"])
    return manifest


def validate(manifest: dict, simulate: str = "none") -> dict:
    extra = config.SIMULATION_DIR / "bad_rows.csv" if simulate.startswith("bad_rows") else None
    # Mode ketat untuk simulasi: satu baris rusak pun menghentikan batch.
    ratio = 0.0 if simulate == "bad_rows_failfast" else config.MAX_REJECT_RATIO
    with timed("validate") as m:
        try:
            result = validate_batch(
                manifest["raw_path"],
                manifest["batch_id"],
                max_reject_ratio=ratio,
                extra_rows=extra,
            )
        finally:
            summary = config.QUARANTINE_DIR / f"batch_id={manifest['batch_id']}" / "summary.json"
            if summary.exists():
                s = json.loads(summary.read_text(encoding="utf-8"))
                m.update(
                    rows=s["rows_in"], rejected=s["rows_rejected"], reject_ratio=s["reject_ratio"]
                )
    return result


def transform(manifest: dict, validation: dict) -> dict:
    with timed("transform") as m:
        result = transform_batch(
            validation["validated_path"], manifest["markets_path"], manifest["batch_id"]
        )
        m.update(rows=result["rows_market"], outliers=result["rows_outlier"])
    return result


def load(manifest: dict, transformed: dict) -> dict:
    with timed("load") as m:
        result = load_batch(
            transformed["clean_path"], transformed["national_path"], manifest["markets_path"]
        )
        m.update(
            inserted=result["prices"]["inserted"],
            replaced=result["prices"]["replaced"],
            total=result["prices"]["total"],
        )
    return result


def dbt_build() -> dict:
    """Jalankan `dbt build` (seed, model, dan test) dari root repo."""
    cmd = [
        config.DBT_BIN,
        "build",
        "--project-dir",
        str(config.DBT_DIR),
        "--profiles-dir",
        str(config.DBT_DIR),
    ]
    env = {**os.environ, "DUCKDB_PATH": str(config.WAREHOUSE_PATH), "DBT_USE_COLORS": "false"}
    with timed("dbt_build"):
        proc = subprocess.run(cmd, cwd=config.PROJECT_DIR, env=env, capture_output=True, text=True)
        tail = proc.stdout.strip().splitlines()[-3:]
        for line in tail:
            log.info("dbt: %s", line)
        if proc.returncode != 0:
            log.error("dbt build gagal:\n%s", proc.stdout[-4000:] + proc.stderr[-2000:])
            raise DbtBuildFailed(f"dbt build gagal (exit {proc.returncode})")
    return {"returncode": proc.returncode, "ringkasan": tail}


def commit_watermark(manifest: dict, loaded: dict) -> dict:
    """Watermark baru disimpan hanya setelah load dan dbt build sukses."""
    with timed("commit_watermark") as m:
        before = load_state(config.STATE_FILE).get("watermark_date")
        state = save_state(
            config.STATE_FILE,
            watermark_date=loaded["max_date"],
            last_batch_id=manifest["batch_id"],
            source_hash=manifest["source_hash"],
        )
        m.update(watermark_before=before, watermark_after=state["watermark_date"])
    log.info("Watermark: %s -> %s", before, state["watermark_date"])
    return state


def analyze() -> dict:
    from src.analytics.common import rel
    from src.analytics.eda import run_eda
    from src.analytics.model import run_model
    from src.analytics.summary import write_summary

    with timed("analyze") as m:
        eda = run_eda()
        model = run_model()
        path = write_summary(eda, model)
        m.update(model=model["model_dipakai"], ap_uji=model["ap_uji"][model["model_dipakai"]])
    return {"ringkasan": rel(path), "model_dipakai": model["model_dipakai"]}


def health(max_date: str | None = None) -> dict:
    with timed("check_health") as m:
        report = check_health(reference_date=_parse_date(max_date))
        m.update(health_status=report["status"])
        if report["status"] == "FAIL":
            raise HealthCheckFailed(json.dumps(report["checks"], ensure_ascii=False))
    return report


def run_all(
    max_date: str | None = None,
    simulate: str = "none",
    source_file: str | None = None,
    markets_file: str | None = None,
    analytics: bool = True,
) -> dict:
    manifest = ingest(max_date, simulate, source_file, markets_file)
    validation = validate(manifest, simulate)
    transformed = transform(manifest, validation)
    loaded = load(manifest, transformed)
    dbt_build()
    state = commit_watermark(manifest, loaded)
    result = {"batch_id": manifest["batch_id"], "watermark": state["watermark_date"]}
    if analytics:
        result["analytics"] = analyze()
    result["health"] = health(max_date)["status"]
    return result


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    parser = argparse.ArgumentParser(description="Pipeline harga pangan WFP")
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("run", help="jalankan semua tahap")
    run.add_argument("--max-date", help="batas tanggal data (YYYY-MM-DD), untuk simulasi")
    run.add_argument("--simulate", choices=SIMULATIONS, default="none")
    run.add_argument("--source-file", help="CSV harga lokal (tanpa unduh HDX)")
    run.add_argument("--markets-file", help="CSV registri pasar lokal")
    run.add_argument("--no-analytics", action="store_true")
    hc = sub.add_parser("health", help="cek kesehatan pipeline saja")
    hc.add_argument("--max-date")
    sub.add_parser("dbt", help="jalankan dbt build saja (dipakai BashOperator di DAG)")
    args = parser.parse_args(argv)
    try:
        if args.command == "dbt":
            result = dbt_build()
        elif args.command == "run":
            result = run_all(
                args.max_date,
                args.simulate,
                args.source_file,
                args.markets_file,
                analytics=not args.no_analytics,
            )
        else:
            result = health(args.max_date)
    except PIPELINE_ERRORS as exc:
        log.error("Pipeline berhenti, %s: %s", type(exc).__name__, exc)
        raise SystemExit(1) from None
    print(json.dumps(result, indent=2, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
