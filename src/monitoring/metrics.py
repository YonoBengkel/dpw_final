"""Metrik per tahap pipeline, disimpan satu baris JSON per kejadian (JSONL)."""

from __future__ import annotations

import json
import os
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from src import config


def current_run_id() -> str:
    # Airflow mengisi AIRFLOW_CTX_DAG_RUN_ID untuk setiap task; di CLI dibuat sendiri.
    run_id = os.getenv("AIRFLOW_CTX_DAG_RUN_ID") or os.getenv("PIPELINE_RUN_ID")
    if not run_id:
        run_id = "cli__" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
        os.environ["PIPELINE_RUN_ID"] = run_id
    return run_id


def record(step: str, status: str, duration_s: float, path: Path | None = None, **extra):
    path = Path(path or config.METRICS_FILE)
    path.parent.mkdir(parents=True, exist_ok=True)
    event = {
        "ts": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "run_id": current_run_id(),
        "step": step,
        "status": status,
        "duration_s": round(duration_s, 3),
        **extra,
    }
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(event, ensure_ascii=False, default=str) + "\n")
    return event


@contextmanager
def timed(step: str, path: Path | None = None):
    """Catat durasi dan status tahap; detail tambahan diisi lewat dict yang di-yield."""
    extra: dict = {}
    start = time.perf_counter()
    try:
        yield extra
    except Exception as exc:
        record(step, "failed", time.perf_counter() - start, path, error=type(exc).__name__, **extra)
        raise
    record(step, "success", time.perf_counter() - start, path, **extra)


def read_events(path: Path | None = None) -> list[dict]:
    path = Path(path or config.METRICS_FILE)
    if not path.exists():
        return []
    with path.open(encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]
