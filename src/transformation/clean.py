"""Tahap transformasi (Polars lazy): pisahkan rata-rata nasional, gabungkan registri pasar,
standardisasi teks, dan tandai outlier harga."""

from __future__ import annotations

import logging
from pathlib import Path

import polars as pl

from src import config

log = logging.getLogger(__name__)


class TransformError(RuntimeError):
    """Hasil transformasi melanggar asumsi (misalnya join menggandakan baris)."""


def load_markets(markets_path: str | Path) -> pl.DataFrame:
    markets = pl.read_parquet(markets_path).select(
        pl.col("market_id").cast(pl.Int32),
        pl.col("admin1").str.strip_chars().alias("reg_admin1"),
        pl.col("admin2").str.strip_chars().alias("reg_admin2"),
        pl.col("latitude").cast(pl.Float64).alias("reg_latitude"),
        pl.col("longitude").cast(pl.Float64).alias("reg_longitude"),
    )
    if markets["market_id"].is_duplicated().any():
        raise TransformError("Registri pasar memuat market_id ganda")
    return markets


def flag_outliers(lf: pl.LazyFrame) -> pl.LazyFrame:
    """Rasio harga terhadap median nasional komoditas yang sama pada bulan yang sama.

    Rasio di bawah 0,2 atau di atas 5 hampir pasti salah input (misalnya harga per butir
    tercatat sebagai harga per kg). Baris ditandai, tidak dihapus, supaya keputusannya
    bisa dibandingkan saat analisis.
    """
    median = pl.col("price").median().over(["commodity_id", "date"])
    ratio = pl.col("price") / median
    return lf.with_columns(ratio.round(4).alias("outlier_ratio")).with_columns(
        (
            (pl.col("outlier_ratio") < config.OUTLIER_RATIO_LOW)
            | (pl.col("outlier_ratio") > config.OUTLIER_RATIO_HIGH)
        ).alias("is_outlier")
    )


def standardize(lf: pl.LazyFrame) -> pl.LazyFrame:
    """Rapikan teks: spasi ganda dibuang, provinsi dan kabupaten huruf besar seragam."""
    return lf.with_columns(
        pl.col("market").str.replace_all(r"\s+", " ").str.strip_chars(),
        pl.col("admin1").str.to_uppercase(),
        pl.col("admin2").str.to_uppercase(),
        pl.col("date").dt.month_start().alias("month"),
    )


def transform_batch(
    validated_path: str | Path,
    markets_path: str | Path,
    batch_id: str,
    *,
    clean_dir: Path = config.CLEAN_DIR,
) -> dict:
    prices = pl.scan_parquet(validated_path)
    rows_in = prices.select(pl.len()).collect().item()
    markets = load_markets(markets_path)

    national = prices.filter(pl.col("market_id") == config.NATIONAL_AVERAGE_MARKET_ID)
    market_level = prices.filter(pl.col("market_id") != config.NATIONAL_AVERAGE_MARKET_ID)
    rows_market = market_level.select(pl.len()).collect().item()

    enriched = (
        market_level.join(markets.lazy(), on="market_id", how="left")
        .with_columns(
            pl.col("reg_admin1").is_not_null().alias("in_registry"),
            pl.coalesce("admin1", "reg_admin1").alias("admin1"),
            pl.coalesce("admin2", "reg_admin2").alias("admin2"),
            pl.coalesce("latitude", "reg_latitude").alias("latitude"),
            pl.coalesce("longitude", "reg_longitude").alias("longitude"),
        )
        .drop("reg_admin1", "reg_admin2", "reg_latitude", "reg_longitude")
    )
    clean = flag_outliers(standardize(enriched)).collect()
    if clean.height != rows_market:
        raise TransformError(f"Join mengubah jumlah baris: {rows_market} -> {clean.height}")

    out_dir = clean_dir / f"batch_id={batch_id}"
    out_dir.mkdir(parents=True, exist_ok=True)
    clean.write_parquet(out_dir / "prices_clean.parquet")
    national_df = (
        standardize(national)
        .with_columns(
            pl.lit(None, dtype=pl.Float64).alias("outlier_ratio"),
            pl.lit(False).alias("is_outlier"),
        )
        .collect()
    )
    national_df.write_parquet(out_dir / "national_average.parquet")

    stats = {
        "batch_id": batch_id,
        "rows_in": rows_in,
        "rows_market": clean.height,
        "rows_national": national_df.height,
        "rows_outlier": int(clean["is_outlier"].sum()),
        "markets_not_in_registry": int((~clean["in_registry"]).sum()),
        "clean_path": str(out_dir / "prices_clean.parquet"),
        "national_path": str(out_dir / "national_average.parquet"),
    }
    log.info(
        "Transformasi %s: %d baris pasar (%d outlier), %d baris rata-rata nasional",
        batch_id,
        stats["rows_market"],
        stats["rows_outlier"],
        stats["rows_national"],
    )
    return stats
