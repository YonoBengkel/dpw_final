"""Bandingkan performa: pandas vs Polars (eager, lazy) vs DuckDB, dan CSV vs Parquet.

Tugas yang diukur sama untuk semua mesin: median harga bulanan per provinsi dan komoditas
untuk 10 komoditas utama (inti dari mart harga bulanan).

    python scripts/benchmark.py                       # pakai CSV terbaru di data/landing
    python scripts/benchmark.py path/ke/sumber.csv --repeat 5
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
import tempfile
import time
from pathlib import Path

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402
import polars as pl  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src import config  # noqa: E402
from src.analytics.common import ACCENT, TEXT, TEXT_2, save, style_axes  # noqa: E402

MAIN = list(config.MAIN_COMMODITIES)


def run_pandas(csv: Path) -> int:
    df = pd.read_csv(csv, dtype={"market_id": "Int64"})
    df = df[(df["market_id"] != config.NATIONAL_AVERAGE_MARKET_ID) & df["commodity"].isin(MAIN)]
    out = df.groupby(["date", "admin1", "commodity"])["price"].median()
    return len(out)


def run_polars_eager(csv: Path) -> int:
    df = pl.read_csv(csv)
    out = (
        df.filter(
            (pl.col("market_id") != config.NATIONAL_AVERAGE_MARKET_ID)
            & pl.col("commodity").is_in(MAIN)
        )
        .group_by("date", "admin1", "commodity")
        .agg(pl.col("price").median())
    )
    return out.height


def _lazy(lf: pl.LazyFrame) -> int:
    return (
        lf.filter(
            (pl.col("market_id") != config.NATIONAL_AVERAGE_MARKET_ID)
            & pl.col("commodity").is_in(MAIN)
        )
        .group_by("date", "admin1", "commodity")
        .agg(pl.col("price").median())
        .collect()
        .height
    )


def run_polars_lazy_csv(csv: Path) -> int:
    return _lazy(pl.scan_csv(csv))


def run_polars_lazy_parquet(parquet: Path) -> int:
    return _lazy(pl.scan_parquet(parquet))


def run_duckdb_parquet(parquet: Path) -> int:
    names = ", ".join(f"'{c}'" for c in MAIN)
    sql = f"""
        select count(*) from (
            select date, admin1, commodity, median(price)
            from read_parquet('{parquet.as_posix()}')
            where market_id <> {config.NATIONAL_AVERAGE_MARKET_ID} and commodity in ({names})
            group by all
        )
    """
    with duckdb.connect() as con:
        return con.execute(sql).fetchone()[0]


def measure(fn, path: Path, repeat: int) -> dict:
    times, groups = [], None
    for _ in range(repeat):
        start = time.perf_counter()
        groups = fn(path)
        times.append(time.perf_counter() - start)
    return {"median_s": round(statistics.median(times), 3), "groups": groups}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("csv", nargs="?", help="CSV sumber; default CSV terbaru di data/landing")
    parser.add_argument("--repeat", type=int, default=3)
    args = parser.parse_args()
    csv = Path(args.csv) if args.csv else max(config.LANDING_DIR.glob("wfp_food_prices_idn_*.csv"))

    with tempfile.TemporaryDirectory() as tmp:
        parquet = Path(tmp) / "harga.parquet"
        start = time.perf_counter()
        pl.read_csv(csv).write_parquet(parquet, compression="zstd")
        convert_s = time.perf_counter() - start
        cases = {
            "pandas (CSV)": (run_pandas, csv),
            "Polars eager (CSV)": (run_polars_eager, csv),
            "Polars lazy (CSV)": (run_polars_lazy_csv, csv),
            "Polars lazy (Parquet)": (run_polars_lazy_parquet, parquet),
            "DuckDB (Parquet)": (run_duckdb_parquet, parquet),
        }
        results = {name: measure(fn, path, args.repeat) for name, (fn, path) in cases.items()}
        sizes = {"csv_mb": csv.stat().st_size / 1e6, "parquet_mb": parquet.stat().st_size / 1e6}

    groups = {r["groups"] for r in results.values()}
    report = {
        "sumber": csv.name,
        "ulangan": args.repeat,
        "ukuran_mb": {k: round(v, 2) for k, v in sizes.items()},
        "rasio_kompresi": round(sizes["csv_mb"] / sizes["parquet_mb"], 1),
        "konversi_csv_ke_parquet_s": round(convert_s, 3),
        "hasil": results,
        "jumlah_grup_sama": len(groups) == 1,
    }
    out = config.REPORTS_DIR / "benchmark" / "benchmark.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")

    names = list(results)[::-1]
    values = [results[n]["median_s"] for n in names]
    fig, ax = plt.subplots(figsize=(7, 3.2))
    bars = ax.barh(names, values, color=ACCENT, height=0.55)
    ax.bar_label(bars, fmt="%.2f s", fontsize=8, color=TEXT, padding=3)
    style_axes(ax)
    ax.grid(axis="x", color="#e5e5e5")
    ax.grid(axis="y", visible=False)
    ax.set_xlabel(f"Waktu median dari {args.repeat} ulangan (detik)", fontsize=8, color=TEXT_2)
    fastest = min(results, key=lambda n: results[n]["median_s"])
    slowest = max(results, key=lambda n: results[n]["median_s"])
    speedup = results[slowest]["median_s"] / results[fastest]["median_s"]
    ax.set_title(
        f"{fastest} {speedup:.0f}x lebih cepat dari {slowest}; "
        f"Parquet {report['rasio_kompresi']}x lebih kecil dari CSV",
        loc="left",
        fontsize=10,
        color=TEXT,
    )
    fig.tight_layout()
    save(fig, config.REPORTS_DIR / "figures" / "benchmark.png")
    print(json.dumps(report, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
