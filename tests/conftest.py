"""Fixture bersama: data sintetis kecil yang meniru kolom sumber WFP."""

from __future__ import annotations

import polars as pl
import pytest

HEADER = (
    "date,admin1,admin2,market,market_id,latitude,longitude,category,commodity,"
    "commodity_id,unit,priceflag,pricetype,currency,price,usdprice"
)
ROWS = [
    "2026-01-15,,,National Average,974,,,cereals and tubers,Rice,52,KG,actual,Retail,IDR,9000,0.6",
    "2026-01-15,JAWA TIMUR,BANYUWANGI,Pasar Banyuwangi,2895,-8.21,114.37,cereals and tubers,"
    "Rice (medium quality),753,KG,actual,Retail,IDR,14000,0.84",
    "2026-01-15,PAPUA,JAYAPURA,Pasar Baru Sentani,2967,-2.56,140.49,cereals and tubers,"
    "Rice (medium quality),753,KG,actual,Retail,IDR,19000,1.14",
    "2026-02-15,JAWA TIMUR,BANYUWANGI,Pasar  Banyuwangi,2895,-8.21,114.37,cereals and tubers,"
    "Rice (medium quality),753,KG,actual,Retail,IDR,14250,0.85",
    "2026-02-15,PAPUA,JAYAPURA,Pasar Baru Sentani,2967,-2.56,140.49,cereals and tubers,"
    "Rice (medium quality),753,KG,actual,Retail,IDR,19500,1.17",
    "2026-03-15,JAWA TIMUR,BANYUWANGI,Pasar Banyuwangi,2895,-8.21,114.37,cereals and tubers,"
    "Rice (medium quality),753,KG,actual,Retail,IDR,14500,0.87",
]
MARKETS = (
    "market_id,market,countryiso3,admin1,admin2,latitude,longitude\n"
    "974,National Average,IDN,,,,\n"
    "2895,Pasar Banyuwangi,IDN,JAWA TIMUR,BANYUWANGI,-8.21,114.37\n"
    "2967,Pasar Baru Sentani,IDN,PAPUA,JAYAPURA,-2.56,140.49\n"
)


@pytest.fixture
def source_files(tmp_path):
    prices = tmp_path / "prices.csv"
    prices.write_text(HEADER + "\n" + "\n".join(ROWS) + "\n", encoding="utf-8")
    markets = tmp_path / "markets.csv"
    markets.write_text(MARKETS, encoding="utf-8")
    return prices, markets


@pytest.fixture
def raw_batch(tmp_path, source_files):
    """Batch mentah (semua kolom teks) seperti keluaran tahap ingestion."""
    prices, markets = source_files
    raw = tmp_path / "raw.parquet"
    pl.read_csv(prices, infer_schema=False).with_columns(
        pl.lit("uji").alias("_batch_id"), pl.lit("hashuji").alias("_source_hash")
    ).write_parquet(raw)
    markets_parquet = tmp_path / "markets.parquet"
    pl.read_csv(markets, infer_schema=False).write_parquet(markets_parquet)
    return raw, markets_parquet


@pytest.fixture
def clean_batch(tmp_path, raw_batch):
    """Batch yang sudah lolos validasi dan transformasi: (statistik transform, path registri)."""
    from src.transformation.clean import transform_batch
    from src.validation.validate import validate_batch

    raw, markets = raw_batch
    validated = validate_batch(
        raw, "uji", validated_dir=tmp_path / "v", quarantine_dir=tmp_path / "q"
    )
    stats = transform_batch(validated["validated_path"], markets, "uji", clean_dir=tmp_path / "c")
    return stats, markets
