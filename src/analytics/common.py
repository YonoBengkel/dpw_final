"""Fungsi bersama tahap analitik: baca mart dari warehouse dan gaya grafik."""

from __future__ import annotations

import os
from pathlib import Path

import duckdb
import matplotlib
import polars as pl

matplotlib.use("Agg")  # tanpa layar: grafik langsung ditulis ke PNG
import matplotlib.pyplot as plt  # noqa: E402

from src import config  # noqa: E402

TEXT = "#191919"
TEXT_2 = "#666666"
GRID = "#e5e5e5"
ACCENT = "#257de0"  # warna seri utama
MUTED = "#b3b3b3"  # pembanding (baseline)


def read_mart(sql: str, warehouse: Path = config.WAREHOUSE_PATH) -> pl.DataFrame:
    """Jalankan query baca-saja ke warehouse dan kembalikan DataFrame Polars."""
    with duckdb.connect(str(warehouse), read_only=True) as con:
        return con.sql(sql).pl()


def rel(path: Path | str) -> str:
    """Path relatif ke folder proyek, agar laporan yang di-commit tidak memuat path mesin."""
    resolved = Path(path).resolve()
    try:
        return resolved.relative_to(Path(config.PROJECT_DIR).resolve()).as_posix()
    except ValueError:
        return resolved.name


def lineage(warehouse: Path = config.WAREHOUSE_PATH) -> dict:
    """Jejak asal data analisis: hash sumber, batch, dan bulan terakhir di warehouse."""
    with duckdb.connect(str(warehouse), read_only=True) as con:
        hashes = con.execute(
            "select distinct _source_hash from staging.wfp_prices order by 1"
        ).fetchall()
        batches = con.execute(
            "select distinct _batch_id from staging.wfp_prices order by 1"
        ).fetchall()
        last = con.execute(
            "select max(month_date) from main.mart_harga_bulanan_provinsi"
        ).fetchone()[0]
    return {
        "warehouse": rel(warehouse),
        "mart": "main.mart_harga_bulanan_provinsi",
        "source_hash": [h[0] for h in hashes],
        "batch_id": [b[0] for b in batches],
        "bulan_terakhir": last.isoformat() if last else None,
        "pipeline_version": os.getenv("PIPELINE_VERSION", "lokal"),
    }


def style_axes(ax, title: str | None = None) -> None:
    ax.set_facecolor("white")
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(MUTED)
    ax.tick_params(colors=TEXT_2, labelsize=8)
    if title:
        ax.set_title(title, loc="left", fontsize=9, color=TEXT)


def save(fig, path: Path) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, dpi=150, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    return rel(path)


BULAN = (
    "Januari Februari Maret April Mei Juni Juli Agustus September Oktober November Desember"
).split()


def nama_bulan(month) -> str:
    return f"{BULAN[month.month - 1]} {month.year}"


def rupiah(value: float) -> str:
    return f"Rp{value:,.0f}".replace(",", ".")
