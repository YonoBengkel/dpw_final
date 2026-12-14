import json

import polars as pl
import pytest
from pydantic import ValidationError

from src import config
from src.validation.contract import REQUIRED_COLUMNS, PriceRecord
from src.validation.validate import DataContractError, validate_batch

GOOD = {
    "date": "2026-11-15",
    "admin1": "JAWA TIMUR",
    "admin2": "BANYUWANGI",
    "market": "Pasar Banyuwangi",
    "market_id": "2895",
    "latitude": "-8.21",
    "longitude": "114.37",
    "category": "cereals and tubers",
    "commodity": "Rice (medium quality)",
    "commodity_id": "753",
    "unit": "KG",
    "priceflag": "actual",
    "pricetype": "Retail",
    "currency": "IDR",
    "price": "14000",
    "usdprice": "0.77",
}
BAD_ROWS = pl.read_csv(config.SIMULATION_DIR / "bad_rows.csv", infer_schema=False)


def test_baris_valid_lolos():
    record = PriceRecord.model_validate(GOOD)
    assert record.price == 14000 and record.market_id == 2895


def test_rata_rata_nasional_boleh_tanpa_lokasi():
    row = {**GOOD, "market_id": "974", "admin1": "", "latitude": None, "longitude": None}
    assert PriceRecord.model_validate(row).admin1 is None


@pytest.mark.parametrize("row", list(BAD_ROWS.iter_rows(named=True)), ids=BAD_ROWS["_skenario"])
def test_setiap_baris_simulasi_ditolak(row):
    """Tidak boleh ada baris simulasi yang lolos dan ikut masuk warehouse."""
    with pytest.raises(ValidationError):
        PriceRecord.model_validate({c: row[c] for c in REQUIRED_COLUMNS})


def test_batch_memisahkan_karantina_dan_duplikat(tmp_path, raw_batch):
    raw, _ = raw_batch
    df = pl.read_parquet(raw)
    pl.concat([df, df.head(2)]).write_parquet(raw)  # dua baris kembar
    summary = validate_batch(
        raw,
        "uji",
        validated_dir=tmp_path / "v",
        quarantine_dir=tmp_path / "q",
        max_reject_ratio=1.0,  # uji ini fokus ke pemisahan, bukan ambang rasio
        extra_rows=config.SIMULATION_DIR / "bad_rows.csv",
    )
    assert summary["rows_in"] == 6 + 2 + 12
    assert summary["rows_valid"] == 6
    assert summary["rows_rejected"] == 14
    rejected = pl.read_csv(summary["quarantine_path"])
    assert rejected["_reasons"].str.contains("duplikat").sum() == 2
    valid = pl.read_parquet(summary["validated_path"])
    assert valid.schema["date"] == pl.Date and valid.schema["price"] == pl.Float64


def test_batch_gagal_bila_rasio_tolak_terlampaui(tmp_path, raw_batch):
    raw, _ = raw_batch
    with pytest.raises(DataContractError, match="melebihi batas"):
        validate_batch(
            raw,
            "uji",
            validated_dir=tmp_path / "v",
            quarantine_dir=tmp_path / "q",
            max_reject_ratio=0.01,
            extra_rows=config.SIMULATION_DIR / "bad_rows.csv",
        )
    summary = json.loads((tmp_path / "q" / "batch_id=uji" / "summary.json").read_text())
    assert summary["rows_rejected"] == 12  # karantina tetap ditulis untuk diperiksa
    assert len(list((tmp_path / "q" / "batch_id=uji").glob("rejected_*.csv"))) == 1


def test_batch_bersih_tidak_menulis_berkas_karantina(tmp_path, raw_batch):
    raw, _ = raw_batch
    summary = validate_batch(
        raw, "uji", validated_dir=tmp_path / "v", quarantine_dir=tmp_path / "q"
    )
    assert summary["rows_rejected"] == 0 and summary["quarantine_path"] is None


def test_kolom_wajib_hilang(tmp_path, raw_batch):
    raw, _ = raw_batch
    pl.read_parquet(raw).drop("price").write_parquet(raw)
    with pytest.raises(DataContractError, match="Kolom wajib hilang"):
        validate_batch(raw, "uji", validated_dir=tmp_path / "v", quarantine_dir=tmp_path / "q")
