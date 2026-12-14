"""Analisis eksploratif dari mart warehouse: tren, gejolak, lonjakan, dan dampak cleaning."""

from __future__ import annotations

import json
import logging
from pathlib import Path

import matplotlib.pyplot as plt
import polars as pl

from src import config
from src.analytics.common import (
    ACCENT,
    lineage,
    read_mart,
    rel,
    save,
    style_axes,
    TEXT,
    TEXT_2,
)

log = logging.getLogger(__name__)
START = "2020-01-01"  # 2018-2019 tidak ada di sumber, jadi tren dimulai 2020


def national_trend(wh: Path) -> pl.DataFrame:
    """Median nasional (median dari median provinsi) per komoditas per bulan.

    Bulan tanpa data diisi null supaya garis grafik terputus, tidak menyambung diam-diam.
    """
    trend = read_mart(
        f"""
        select month_date, nama_komoditas, median(harga_median) as harga,
               count(*) as jumlah_provinsi
        from main.mart_harga_bulanan_provinsi
        where month_date >= date '{START}'
        group by all
        """,
        wh,
    )
    months = pl.date_range(
        trend["month_date"].min(), trend["month_date"].max(), "1mo", eager=True
    ).alias("month_date")
    grid = trend.select("nama_komoditas").unique().join(months.to_frame(), how="cross")
    return grid.join(trend, on=["nama_komoditas", "month_date"], how="left").sort(
        "nama_komoditas", "month_date"
    )


def gaps(trend: pl.DataFrame) -> list[dict]:
    """Rentang bulan kosong per komoditas, untuk dicatat di laporan."""
    missing = trend.filter(pl.col("harga").is_null())
    return (
        missing.group_by("nama_komoditas")
        .agg(
            pl.col("month_date").min().alias("dari"),
            pl.col("month_date").max().alias("sampai"),
            pl.len().alias("jumlah_bulan"),
        )
        .sort("nama_komoditas")
        .to_dicts()
    )


def change_since_start(trend: pl.DataFrame) -> pl.DataFrame:
    trend = trend.drop_nulls("harga")
    first = trend["month_date"].min()
    last = trend["month_date"].max()
    awal = trend.filter(pl.col("month_date") == first).select(
        "nama_komoditas", pl.col("harga").alias("harga_awal")
    )
    akhir = trend.filter(pl.col("month_date") == last).select(
        "nama_komoditas", pl.col("harga").alias("harga_akhir")
    )
    return (
        awal.join(akhir, on="nama_komoditas")
        .with_columns(
            ((pl.col("harga_akhir") / pl.col("harga_awal") - 1) * 100)
            .round(1)
            .alias("perubahan_pct")
        )
        .sort("perubahan_pct", descending=True)
    )


def volatility(wh: Path) -> pl.DataFrame:
    return read_mart(
        """
        select nama_komoditas,
               round(median(volatilitas_mom_pct), 2) as volatilitas_median_pct,
               sum(jumlah_lonjakan_20pct) as jumlah_lonjakan_20pct
        from main.mart_volatilitas
        group by all order by volatilitas_median_pct desc
        """,
        wh,
    )


def top_spikes(wh: Path, n: int = 10) -> pl.DataFrame:
    return read_mart(
        f"""
        select strftime(month_date, '%Y-%m') as bulan, nama_provinsi, nama_komoditas,
               harga_median, perubahan_mom_pct
        from main.mart_harga_bulanan_provinsi
        where month_date >= date '{START}' and perubahan_mom_pct is not null
        order by perubahan_mom_pct desc limit {n}
        """,
        wh,
    )


def regional_gap(wh: Path) -> pl.DataFrame:
    """Selisih provinsi termahal dan termurah pada bulan terakhir."""
    return read_mart(
        """
        with akhir as (
            select * from main.mart_harga_bulanan_provinsi
            where month_date = (select max(month_date) from main.mart_harga_bulanan_provinsi)
        )
        select nama_komoditas,
               min(harga_median) as termurah,
               arg_min(nama_provinsi, harga_median) as provinsi_termurah,
               max(harga_median) as termahal,
               arg_max(nama_provinsi, harga_median) as provinsi_termahal,
               round(max(harga_median) / min(harga_median), 2) as rasio
        from akhir group by all order by rasio desc
        """,
        wh,
    )


def cleaning_impact(wh: Path) -> dict:
    """Seberapa jauh keputusan cleaning mengubah angka analisis."""
    counts = read_mart(
        """
        select
            (select count(*) from staging.wfp_prices) as baris_pasar,
            (select count(*) from staging.wfp_national_average) as baris_rata2_nasional,
            (select count(*) filter (where is_outlier) from staging.wfp_prices) as outlier,
            (select count(*) from main.fct_harga f join main.dim_commodity c
                using (commodity_key) where not c.seri_utama) as baris_seri_lama,
            (select count(*) from main.fct_harga f join main.dim_date d using (date_key)
                join main.dim_commodity c using (commodity_key)
                where c.seri_utama and d.month_date < date '2020-01-01') as baris_2016_2017
        """,
        wh,
    ).row(0, named=True)
    # Efek outlier pada rata-rata: bandingkan rata-rata dengan dan tanpa outlier.
    effect = read_mart(
        """
        with p as (
            select d.month_date, c.nama_komoditas, f.price_idr, f.is_outlier
            from main.fct_harga f
            join main.dim_date d using (date_key)
            join main.dim_commodity c using (commodity_key)
        ), g as (
            select month_date, nama_komoditas,
                   avg(price_idr) as rata2_semua,
                   avg(price_idr) filter (where not is_outlier) as rata2_bersih,
                   count(*) filter (where is_outlier) as n_outlier
            from p group by all having count(*) filter (where is_outlier) > 0
        )
        select nama_komoditas, strftime(month_date, '%Y-%m') as bulan, n_outlier,
               round(100 * (rata2_semua / rata2_bersih - 1), 2) as selisih_rata2_pct
        from g order by abs(selisih_rata2_pct) desc limit 5
        """,
        wh,
    )
    return {"jumlah_baris": counts, "efek_outlier_terbesar": effect.to_dicts()}


def plot_trend(trend: pl.DataFrame, change: pl.DataFrame, most_volatile: str, path: Path) -> str:
    names = change["nama_komoditas"].to_list()  # urut dari kenaikan terbesar
    fig, axes = plt.subplots(2, 5, figsize=(13, 5.2), sharex=True)
    for ax, name in zip(axes.flat, names):
        s = trend.filter(pl.col("nama_komoditas") == name)
        ax.plot(s["month_date"], s["harga"] / 1000, color=ACCENT, linewidth=1.6)
        pct = change.filter(pl.col("nama_komoditas") == name)["perubahan_pct"].item()
        style_axes(ax, f"{name} ({pct:+.0f}%)")
        ax.tick_params(axis="x", labelrotation=0)
    for ax in axes[:, 0]:
        ax.set_ylabel("ribu Rp/kg", fontsize=8, color=TEXT_2)
    top = change.row(0, named=True)
    fig.suptitle(
        f"{top['nama_komoditas']} naik paling tinggi sejak Jan 2020 "
        f"({top['perubahan_pct']:+.0f}%); {most_volatile.lower()} paling bergejolak",
        x=0.01,
        ha="left",
        fontsize=11,
        color=TEXT,
    )
    fig.text(
        0.01,
        -0.02,
        "Median nasional dari harga median provinsi, tanpa outlier. Garis terputus menandai "
        "bulan tanpa data di sumber. Sumber: WFP via HDX, diolah pipeline.",
        fontsize=8,
        color=TEXT_2,
    )
    fig.tight_layout()
    return save(fig, path)


def plot_volatility(vol: pl.DataFrame, path: Path) -> str:
    data = vol.sort("volatilitas_median_pct")
    fig, ax = plt.subplots(figsize=(7, 4))
    bars = ax.barh(data["nama_komoditas"], data["volatilitas_median_pct"], color=ACCENT, height=0.6)
    ax.bar_label(bars, fmt="%.1f", fontsize=8, color=TEXT, padding=3)
    style_axes(ax)
    ax.grid(axis="x", color="#e5e5e5")
    ax.grid(axis="y", visible=False)
    ax.set_xlabel(
        "Simpangan baku perubahan harga bulanan (%), median 34 provinsi",
        fontsize=8,
        color=TEXT_2,
    )
    top = vol.row(0, named=True)
    ax.set_title(
        f"{top['nama_komoditas']} paling bergejolak "
        f"(±{top['volatilitas_median_pct']:.0f}% per bulan)",
        loc="left",
        fontsize=10,
        color=TEXT,
    )
    fig.tight_layout()
    return save(fig, path)


def run_eda(warehouse: Path = config.WAREHOUSE_PATH, out_dir: Path = config.REPORTS_DIR) -> dict:
    trend = national_trend(warehouse)
    change = change_since_start(trend)
    vol = volatility(warehouse)
    result = {
        "lineage": lineage(warehouse),
        "bulan_kosong": gaps(trend),
        "perubahan_sejak_2020": change.to_dicts(),
        "volatilitas": vol.to_dicts(),
        "lonjakan_terbesar": top_spikes(warehouse).to_dicts(),
        "kesenjangan_wilayah": regional_gap(warehouse).to_dicts(),
        "dampak_cleaning": cleaning_impact(warehouse),
        "grafik": [
            plot_trend(
                trend,
                change,
                vol["nama_komoditas"][0],
                out_dir / "figures" / "tren_harga_nasional.png",
            ),
            plot_volatility(vol, out_dir / "figures" / "volatilitas_komoditas.png"),
        ],
    }
    out = out_dir / "analytics" / "eda_summary.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    log.info("EDA selesai: %s", rel(out))
    return result
