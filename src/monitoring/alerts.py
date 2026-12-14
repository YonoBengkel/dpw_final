"""Alert ke Discord lewat webhook, plus callback Airflow untuk retry, gagal, dan sukses.

URL webhook hanya dibaca dari environment (`DISCORD_WEBHOOK_URL`, diisi lewat `.env`).
URL itu tidak pernah ditulis ke log: bila pengiriman gagal, yang dicatat hanya nama jenis
error-nya, karena pesan error requests bisa memuat URL lengkap beserta token webhook.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timezone

import requests

log = logging.getLogger(__name__)
ENV_VAR = "DISCORD_WEBHOOK_URL"
MAX_CONTENT = 1900  # batas Discord 2000 karakter per pesan


def send_alert(message: str, *, session: requests.Session | None = None) -> bool:
    """Kirim pesan; kembalikan True bila terkirim. Tidak pernah melempar error."""
    url = os.getenv(ENV_VAR, "").strip()
    if not url:
        log.warning("ALERT (webhook belum diatur, hanya dicatat di log): %s", message)
        return False
    try:
        response = (session or requests).post(
            url, json={"content": message[:MAX_CONTENT]}, timeout=10
        )
        response.raise_for_status()
        log.info("Alert terkirim ke Discord (HTTP %s)", response.status_code)
        return True
    except Exception as exc:  # alert tidak boleh menggagalkan pipeline
        log.error("Alert gagal dikirim: %s", type(exc).__name__)
        return False


def _describe(context: dict) -> dict:
    ti = context.get("ti") or context.get("task_instance")
    dag_run = context.get("dag_run")
    return {
        "dag_id": getattr(ti, "dag_id", None) or getattr(dag_run, "dag_id", "-"),
        "task_id": getattr(ti, "task_id", "-"),
        "run_id": getattr(ti, "run_id", None) or getattr(dag_run, "run_id", "-"),
        "try_number": getattr(ti, "try_number", "-"),
        "waktu": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }


def _error_text(context: dict) -> str:
    exc = context.get("exception")
    if exc is None:
        return "-"
    return f"{type(exc).__name__}: {str(exc)[:300]}"


def on_task_failure(context: dict) -> None:
    d = _describe(context)
    send_alert(
        f":red_circle: **TASK GAGAL** `{d['dag_id']}.{d['task_id']}`\n"
        f"run `{d['run_id']}`, percobaan ke-{d['try_number']}\n"
        f"error: {_error_text(context)}\nwaktu {d['waktu']}"
    )


def on_task_retry(context: dict) -> None:
    d = _describe(context)
    send_alert(
        f":orange_circle: **RETRY** `{d['dag_id']}.{d['task_id']}` "
        f"(percobaan ke-{d['try_number']} gagal, dicoba ulang)\n"
        f"error: {_error_text(context)}"
    )


def on_dag_success(context: dict) -> None:
    d = _describe(context)
    send_alert(f":green_circle: **PIPELINE SUKSES** `{d['dag_id']}` run `{d['run_id']}`")


def on_dag_failure(context: dict) -> None:
    d = _describe(context)
    send_alert(f":red_circle: **PIPELINE GAGAL** `{d['dag_id']}` run `{d['run_id']}`")
