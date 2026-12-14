"""Dataset analitik dari mart: satu baris per provinsi, komoditas, dan bulan (sejak 2020)."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import polars as pl

from src import config
from src.analytics.common import read_mart

KEY = ["admin1", "commodity_key"]
NUMERIC = ["r0", "r1", "r2", "s12", "dev12", "r_nat0", "rel_nat", "bulan_target"]
CATEGORICAL = ["komoditas_kode", "wilayah_kode"]
FEATURES = NUMERIC + CATEGORICAL
SPIKE_THRESHOLD = 0.10  # lonjakan: harga bulan depan naik >= 10%


def build_dataset(warehouse: Path = config.WAREHOUSE_PATH) -> pl.DataFrame:
    """Fitur hanya memakai data sampai bulan t; target adalah perubahan ke bulan t+1."""
    df = read_mart(
        """
        select month_date, admin1, nama_provinsi, wilayah, commodity_key, nama_komoditas,
               harga_median as harga
        from main.mart_harga_bulanan_provinsi
        where month_date >= date '2020-01-01'
        """,
        warehouse,
    )
    base = df.select(*KEY, "month_date", "harga")

    def shifted(months: int, name: str) -> pl.DataFrame:
        # months > 0: harga dari bulan lampau; months < 0: harga bulan berikutnya.
        return base.with_columns(pl.col("month_date").dt.offset_by(f"{months}mo")).rename(
            {"harga": name}
        )

    for months, name in [(1, "p1"), (2, "p2"), (3, "p3"), (11, "p11"), (12, "p12")]:
        df = df.join(shifted(months, name), on=KEY + ["month_date"], how="left")
    df = df.join(shifted(-1, "p_next"), on=KEY + ["month_date"], how="left")
    df = df.sort(KEY + ["month_date"])  # join tidak menjamin urutan; rolling butuh urut

    komoditas = sorted(df["commodity_key"].unique().to_list())
    wilayah = sorted(df["wilayah"].unique().to_list())
    rolling12 = pl.col("harga").rolling_mean_by("month_date", window_size="12mo")
    national = pl.col("harga").median().over(["commodity_key", "month_date"])
    return df.with_columns(
        (pl.col("harga") / pl.col("p1")).log().alias("r0"),
        (pl.col("p1") / pl.col("p2")).log().alias("r1"),
        (pl.col("p2") / pl.col("p3")).log().alias("r2"),
        (pl.col("p11") / pl.col("p12")).log().alias("s12"),
        (pl.col("harga") / rolling12.over(KEY)).log().alias("dev12"),
        (pl.col("harga") / national).log().alias("rel_nat"),
        pl.col("month_date").dt.offset_by("1mo").alias("target_month"),
        (pl.col("p_next") / pl.col("harga")).log().alias("y"),
        pl.col("commodity_key")
        .replace_strict(komoditas, list(range(len(komoditas))))
        .alias("komoditas_kode"),
        pl.col("wilayah").replace_strict(wilayah, list(range(len(wilayah)))).alias("wilayah_kode"),
    ).with_columns(
        pl.col("r0").median().over(["commodity_key", "month_date"]).alias("r_nat0"),
        pl.col("target_month").dt.month().alias("bulan_target"),
        (pl.col("y") >= np.log(1 + SPIKE_THRESHOLD)).alias("lonjakan"),
    )


def to_matrix(df: pl.DataFrame) -> np.ndarray:
    return df.select(FEATURES).to_numpy().astype(float)
