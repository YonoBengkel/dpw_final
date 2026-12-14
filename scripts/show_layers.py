"""Tampilkan isi setiap lapisan data untuk demo: raw, validated, karantina, clean, warehouse.

python scripts/show_layers.py              # ringkasan semua lapisan
python scripts/show_layers.py --sql sql/demo.sql   # jalankan query dari berkas
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import duckdb
import polars as pl

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src import config  # noqa: E402

pl.Config.set_tbl_rows(20)
pl.Config.set_tbl_width_chars(150)
pl.Config.set_fmt_str_lengths(28)
BASE = ["date", "admin1", "market", "commodity", "price"]


def latest(pattern: str, base: Path) -> Path | None:
    files = sorted(base.glob(pattern), key=lambda p: p.stat().st_mtime)
    return files[-1] if files else None


def show_files() -> None:
    layers = [
        (
            "RAW (Parquet, semua kolom teks)",
            "prices/batch_id=*/part-0.parquet",
            config.RAW_DIR,
            BASE + ["_batch_id"],
        ),
        (
            "VALIDATED (lolos kontrak, sudah bertipe)",
            "batch_id=*/part-0.parquet",
            config.VALIDATED_DIR,
            BASE + ["market_id"],
        ),
        (
            "CLEAN (hasil transformasi)",
            "batch_id=*/prices_clean.parquet",
            config.CLEAN_DIR,
            BASE + ["month", "outlier_ratio", "is_outlier"],
        ),
    ]
    for title, pattern, base, columns in layers:
        path = latest(pattern, base)
        if path is None:
            print(f"\n== {title}: belum ada")
            continue
        df = pl.read_parquet(path)
        print(f"\n== {title}: {path.relative_to(config.PROJECT_DIR)} ({df.height} baris)")
        print(df.select(columns).head(3))
    rejected = latest("batch_id=*/rejected_*.csv", config.QUARANTINE_DIR)
    if rejected is not None:
        df = pl.read_csv(rejected, infer_schema=False)
        print(f"\n== KARANTINA: {rejected.relative_to(config.PROJECT_DIR)} ({df.height} baris)")
        if df.height:
            print(df.select("date", "commodity", "price", "unit", "_reasons").head(12))


def show_warehouse(sql_file: Path | None) -> None:
    with duckdb.connect(str(config.WAREHOUSE_PATH), read_only=True) as con:
        if sql_file:
            for statement in [s.strip() for s in sql_file.read_text().split(";") if s.strip()]:
                head = statement.splitlines()[0]
                print("\n" + (head if head.startswith("--") else f"-- {head}"))
                print(con.sql(statement).pl())
            return
        print("\n== WAREHOUSE (DuckDB): jumlah baris per tabel")
        tables = con.execute(
            "select schema_name, table_name from duckdb_tables() order by 1, 2"
        ).fetchall()
        counts = [
            (
                schema,
                table,
                con.execute(f'select count(*) from "{schema}"."{table}"').fetchall()[0][0],
            )
            for schema, table in tables
        ]
        print(pl.DataFrame(counts, schema=["skema", "tabel", "baris"], orient="row"))
        print("\n== MART harga bulanan provinsi (bulan terakhir, 5 baris)")
        print(
            con.sql(
                "select month_date, nama_provinsi, nama_komoditas, harga_median, "
                "perubahan_mom_pct from main.mart_harga_bulanan_provinsi "
                "where month_date = (select max(month_date) from main.mart_harga_bulanan_provinsi) "
                "order by perubahan_mom_pct desc nulls last limit 5"
            ).pl()
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--sql", type=Path, help="berkas .sql berisi query dipisah titik koma")
    args = parser.parse_args()
    if not args.sql:
        show_files()
    show_warehouse(args.sql)


if __name__ == "__main__":
    main()
