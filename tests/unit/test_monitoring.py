import logging
from datetime import date

import pytest

from src.modeling.load import load_batch
from src.monitoring import alerts
from src.monitoring.health import check_health, failure_rate
from src.monitoring.metrics import read_events, timed

SECRET_URL = "https://discord.com/api/webhooks/123/token-rahasia"


class FailingSession:
    def post(self, url, **kwargs):
        raise ConnectionError(f"gagal menghubungi {url}")


class OkResponse:
    status_code = 204

    def raise_for_status(self):
        pass


class OkSession:
    def __init__(self):
        self.sent = []

    def post(self, url, json, timeout):
        self.sent.append(json["content"])
        return OkResponse()


def test_tanpa_webhook_alert_hanya_dicatat(monkeypatch, caplog):
    monkeypatch.delenv(alerts.ENV_VAR, raising=False)
    with caplog.at_level(logging.WARNING):
        assert alerts.send_alert("uji") is False
    assert "webhook belum diatur" in caplog.text


def test_url_webhook_tidak_pernah_masuk_log(monkeypatch, caplog):
    monkeypatch.setenv(alerts.ENV_VAR, SECRET_URL)
    with caplog.at_level(logging.DEBUG):
        assert alerts.send_alert("uji", session=FailingSession()) is False
    assert "ConnectionError" in caplog.text
    assert "token-rahasia" not in caplog.text


def test_callback_gagal_mengirim_ringkasan(monkeypatch):
    monkeypatch.setenv(alerts.ENV_VAR, SECRET_URL)
    session = OkSession()
    monkeypatch.setattr(alerts, "requests", session)

    class TI:
        dag_id, task_id, run_id, try_number = "dag_uji", "ingest", "manual__1", 2

    alerts.on_task_failure({"ti": TI(), "exception": ValueError("sumber mati")})
    assert "TASK GAGAL" in session.sent[0] and "ValueError: sumber mati" in session.sent[0]


def test_metrik_mencatat_sukses_dan_gagal(tmp_path, monkeypatch):
    monkeypatch.setenv("PIPELINE_RUN_ID", "run-uji")
    path = tmp_path / "m.jsonl"
    with timed("ingest", path) as m:
        m["rows"] = 10
    with pytest.raises(RuntimeError):
        with timed("validate", path):
            raise RuntimeError("rusak")
    events = read_events(path)
    assert [(e["step"], e["status"]) for e in events] == [
        ("ingest", "success"),
        ("validate", "failed"),
    ]
    assert events[0]["rows"] == 10 and events[1]["error"] == "RuntimeError"


def test_failure_rate_per_run():
    events = [
        {"run_id": "a", "status": "success"},
        {"run_id": "b", "status": "failed"},
        {"run_id": "b", "status": "success"},
        {"run_id": "c", "status": "success"},
    ]
    assert failure_rate(events) == {"runs": 3, "failed": 1, "rate": 0.333}


def test_health_fail_bila_data_basi(tmp_path, clean_batch):
    stats, markets = clean_batch
    warehouse = tmp_path / "wh.duckdb"
    load_batch(stats["clean_path"], stats["national_path"], markets, warehouse=warehouse)
    kwargs = dict(
        warehouse=warehouse, metrics_file=tmp_path / "m.jsonl", out_file=tmp_path / "h.json"
    )
    assert check_health(reference_date=date(2026, 4, 1), **kwargs)["status"] == "PASS"
    assert check_health(reference_date=date(2026, 12, 1), **kwargs)["status"] == "FAIL"


def test_cli_gagal_dikenal_keluar_dengan_kode_1_tanpa_traceback(monkeypatch, caplog):
    from src import pipeline

    def gagal(max_date=None):
        raise pipeline.HealthCheckFailed("data terlalu lama")

    monkeypatch.setattr(pipeline, "health", gagal)
    with pytest.raises(SystemExit) as exc:
        pipeline.main(["health"])
    assert exc.value.code == 1
    assert "Pipeline berhenti, HealthCheckFailed: data terlalu lama" in caplog.text
