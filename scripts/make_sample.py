"""Buat subset kecil data WFP untuk CI dan uji cepat (data/sample/).

Isi: 3 provinsi x 10 komoditas utama sejak Januari 2025, ditambah 3 bulan baris rata-rata
nasional (2020) supaya pemisahan baris nasional ikut teruji. Lisensi sumber CC BY-IGO
mengizinkan redistribusi dengan atribusi (lihat data/sample/README.md).

    python scripts/make_sample.py data/landing/wfp_food_prices_idn_<hash>.csv \
        data/landing/wfp_markets_idn_<hash>.csv
"""

from __future__ import annotations

import sys
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src import config  # noqa: E402

PROVINCES = ("DKI JAKARTA", "JAWA TIMUR", "PAPUA")
OUT = ROOT / "data" / "sample"


def main(prices_csv: str, markets_csv: str) -> None:
    prices = pl.read_csv(prices_csv, infer_schema=False).filter(
        ~pl.col("date").str.starts_with("#")
    )
    market_rows = prices.filter(
        pl.col("admin1").is_in(PROVINCES)
        & pl.col("commodity").is_in(config.MAIN_COMMODITIES)
        & (pl.col("date") >= "2025-01-01")
    )
    national = prices.filter(
        (pl.col("market_id") == str(config.NATIONAL_AVERAGE_MARKET_ID))
        & pl.col("date").is_between(pl.lit("2020-01-01"), pl.lit("2020-03-31"))
    )
    sample = pl.concat([national, market_rows]).sort("date", "market_id", "commodity_id")
    ids = sample["market_id"].unique()
    markets = pl.read_csv(markets_csv, infer_schema=False).filter(
        pl.col("market_id").is_in(ids.to_list())
    )
    OUT.mkdir(parents=True, exist_ok=True)
    sample.write_csv(OUT / "wfp_food_prices_idn_sample.csv")
    markets.write_csv(OUT / "wfp_markets_idn_sample.csv")
    print(f"Sampel: {sample.height} baris harga, {markets.height} pasar -> {OUT}")


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    main(sys.argv[1], sys.argv[2])
