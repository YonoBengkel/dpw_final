from datetime import date

import polars as pl
import pytest
import requests

from src.ingestion import hdx
from src.ingestion.http_client import (
    RetryPolicy,
    SourceUnavailableError,
    backoff_delay,
    request_with_retry,
)
from src.ingestion.ingest import make_batch_id, run_ingestion, write_raw_batch
from src.ingestion.state import load_state, save_state

FAST = RetryPolicy(max_attempts=3, base_delay=0.01, max_delay=0.05)


class FakeResponse:
    def __init__(self, status=200, headers=None, chunks=(b"",)):
        self.status_code = status
        self.headers = headers or {}
        self._chunks = chunks

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}")

    def iter_content(self, size):
        yield from self._chunks

    def json(self):
        return {"success": True, "result": {}}

    def close(self):
        pass


class FakeSession:
    """Mengembalikan respons (atau melempar error) sesuai urutan skenario."""

    def __init__(self, outcomes):
        self.outcomes = list(outcomes)
        self.calls = 0

    def request(self, method, url, **kwargs):
        self.calls += 1
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


def test_backoff_eksponensial_dan_dibatasi():
    policy = RetryPolicy(base_delay=2.0, max_delay=30.0)
    assert 2.0 <= backoff_delay(1, policy) <= 4.0
    assert 8.0 <= backoff_delay(3, policy) <= 10.0
    assert backoff_delay(10, policy) == 30.0


def test_backoff_menghormati_retry_after():
    assert backoff_delay(1, RetryPolicy(), retry_after="7") == 7.0


def test_retry_saat_503_lalu_berhasil():
    session = FakeSession([FakeResponse(503), FakeResponse(200)])
    response = request_with_retry(session, "GET", "http://x", policy=FAST, sleep=lambda s: None)
    assert response.status_code == 200 and session.calls == 2


def test_429_memakai_header_retry_after():
    waits = []
    session = FakeSession([FakeResponse(429, {"Retry-After": "0.02"}), FakeResponse(200)])
    request_with_retry(session, "GET", "http://x", policy=FAST, sleep=waits.append)
    assert waits == [0.02]


def test_menyerah_setelah_percobaan_habis():
    session = FakeSession([requests.ConnectionError()] * 3)
    with pytest.raises(SourceUnavailableError, match="3 percobaan"):
        request_with_retry(session, "GET", "http://x", policy=FAST, sleep=lambda s: None)
    assert session.calls == 3


def test_404_tidak_diulang():
    session = FakeSession([FakeResponse(404)])
    with pytest.raises(requests.HTTPError):
        request_with_retry(session, "GET", "http://x", policy=FAST, sleep=lambda s: None)
    assert session.calls == 1


def test_unduhan_dilewati_bila_hash_sama(tmp_path):
    dest = tmp_path / "f.csv"
    dest.write_bytes(b"isi")
    resource = hdx.ResourceInfo("r", "http://x", hdx.md5_of(dest), 3, "")
    session = FakeSession([])  # tidak boleh dipanggil sama sekali
    assert hdx.download_resource(session, resource, dest) is False
    assert session.calls == 0


def test_unduhan_ditolak_bila_md5_berbeda(tmp_path):
    resource = hdx.ResourceInfo("r", "http://x", "0" * 32, None, "")
    session = FakeSession([FakeResponse(200, chunks=(b"rusak",))] * 3)
    with pytest.raises(SourceUnavailableError, match="IntegrityError"):
        hdx.download_resource(session, resource, tmp_path / "f.csv", FAST, lambda s: None)
    assert not (tmp_path / "f.csv").exists()


def test_batch_id_deterministik():
    a = make_batch_id("64d2b19ee2c7", date(2026, 4, 14), None)
    assert a == make_batch_id("64d2b19ee2c7", date(2026, 4, 14), None)
    assert a == "64d2b19e_2026-04-14_terbaru"


def test_raw_batch_menyaring_tanggal_dan_baris_hxl(tmp_path, source_files):
    prices, markets = source_files
    text = prices.read_text(encoding="utf-8").splitlines()
    hxl = "#date,#adm1+name,#adm2+name,#loc+market+name,#loc+market+code,#geo+lat,#geo+lon,"
    hxl += "#item+type,#item+name,#item+code,#item+unit,#item+price+flag,#item+price+type,"
    hxl += "#currency,#value,#value+usd"
    prices.write_text("\n".join([text[0], hxl, *text[1:]]) + "\n", encoding="utf-8")
    manifest = write_raw_batch(
        prices, markets, tmp_path / "raw", "abcdef0123", date(2026, 1, 15), date(2026, 2, 28)
    )
    df = pl.read_parquet(manifest["raw_path"])
    assert manifest["rows_source"] == 6  # baris HXL tidak dihitung
    assert set(df["date"]) == {"2026-02-15"}
    assert df["_source_hash"].unique().to_list() == ["abcdef0123"]


def test_watermark_dan_lookback(tmp_path, source_files):
    prices, markets = source_files
    state = tmp_path / "state.json"
    save_state(state, watermark_date="2026-03-15")
    manifest = run_ingestion(
        source_file=str(prices),
        markets_file=str(markets),
        state_file=state,
        raw_dir=tmp_path / "raw",
        lookback_days=31,
    )
    assert manifest["since"] == "2026-02-12"
    assert manifest["rows_batch"] == 3  # Februari (2) dan Maret (1)
    assert load_state(state)["watermark_date"] == "2026-03-15"  # belum di-commit
