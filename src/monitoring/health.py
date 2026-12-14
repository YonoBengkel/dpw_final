"""Pemeriksaan kesehatan pipeline: kesegaran data, rasio karantina, failure rate, durasi."""

from __future__ import annotations

import json
import logging
import statistics
from datetime import date
from pathlib import Path

import duckdb

from src import config
from src.monitoring.metrics import read_events

log = logging.getLogger(__name__)
RECENT_RUNS = 10
MAX_FAILURE_RATE = 0.5


def failure_rate(events: list[dict], runs: int = RECENT_RUNS) -> dict:
    """Persentase run (bukan tahap) yang punya minimal satu tahap gagal."""
    by_run: dict[str, bool] = {}
    for e in events:
        by_run[e["run_id"]] = by_run.get(e["run_id"], False) or e["status"] == "failed"
    recent = list(by_run.items())[-runs:]
    failed = sum(1 for _, f in recent if f)
    return {
        "runs": len(recent),
        "failed": failed,
        "rate": round(failed / len(recent), 3) if recent else 0.0,
    }


def durations(events: list[dict]) -> dict:
    out = {}
    for step in sorted({e["step"] for e in events}):
        values = [e["duration_s"] for e in events if e["step"] == step and e["status"] == "success"]
        if values:
            out[step] = {
                "n": len(values),
                "median_s": round(statistics.median(values), 3),
                "max_s": round(max(values), 3),
            }
    return out


def check_health(
    warehouse: Path = config.WAREHOUSE_PATH,
    metrics_file: Path = config.METRICS_FILE,
    reference_date: date | None = None,
    out_file: Path | None = None,
) -> dict:
    """`reference_date` = tanggal acuan; saat simulasi `max_date`, pakai tanggal itu."""
    reference_date = reference_date or date.today()
    with duckdb.connect(str(warehouse), read_only=True) as con:
        max_date, rows = con.execute(
            "select max(date), count(*) from staging.wfp_prices"
        ).fetchone()
    events = read_events(metrics_file)
    last_validation = next(
        (e for e in reversed(events) if e["step"] == "validate" and "reject_ratio" in e), {}
    )
    age_days = (reference_date - max_date).days if max_date else None
    fr = failure_rate(events)
    checks = {
        "kesegaran_data": {
            "tanggal_terbaru": max_date.isoformat() if max_date else None,
            "tanggal_acuan": reference_date.isoformat(),
            "umur_hari": age_days,
            "batas_hari": config.FRESHNESS_MAX_DAYS,
            "status": (
                "PASS" if age_days is not None and age_days <= config.FRESHNESS_MAX_DAYS else "FAIL"
            ),
        },
        "rasio_karantina": {
            "nilai": last_validation.get("reject_ratio"),
            "batas": config.MAX_REJECT_RATIO,
            "status": (
                "PASS"
                if (last_validation.get("reject_ratio") or 0) <= config.MAX_REJECT_RATIO
                else "WARN"
            ),
        },
        "failure_rate": {
            **fr,
            "batas": MAX_FAILURE_RATE,
            "status": "PASS" if fr["rate"] <= MAX_FAILURE_RATE else "WARN",
        },
    }
    statuses = [c["status"] for c in checks.values()]
    overall = "FAIL" if "FAIL" in statuses else "WARN" if "WARN" in statuses else "PASS"
    report = {
        "status": overall,
        "baris_staging": rows,
        "checks": checks,
        "durasi_tahap": durations(events),
    }
    out = Path(out_file or config.REPORTS_DIR / "monitoring" / "health_latest.json")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    log.info("Health check: %s (data terbaru %s, umur %s hari)", overall, max_date, age_days)
    return report
