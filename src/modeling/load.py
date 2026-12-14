"""Tahap load: upsert batch bersih ke tabel staging DuckDB berdasarkan kunci alami."""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from pathlib import Path

import duckdb

from src import config

log = logging.getLogger(__name__)

PRICE_COLUMNS = (
    "date",
    "market_id",
    "commodity_id",
    "unit",
    "pricetype",
    "month",
    "admin1",
    "admin2",
    "market",
    "latitude",
    "longitude",
    "category",
    "commodity",
    "priceflag",
    "currency",
    "price",
    "usdprice",
    "is_outlier",
    "outlier_ratio",
    "_batch_id",
    "_source_hash",
)
PRICE_TABLE_DDL = """
CREATE TABLE IF NOT EXISTS staging.{table} (
    date DATE NOT NULL,
    market_id INTEGER NOT NULL,
    commodity_id INTEGER NOT NULL,
    unit VARCHAR NOT NULL,
    pricetype VARCHAR NOT NULL,
    month DATE,
    admin1 VARCHAR,
    admin2 VARCHAR,
    market VARCHAR,
    latitude DOUBLE,
    longitude DOUBLE,
    category VARCHAR,
    commodity VARCHAR,
    priceflag VARCHAR,
    currency VARCHAR,
    price DOUBLE,
    usdprice DOUBLE,
    is_outlier BOOLEAN,
    outlier_ratio DOUBLE,
    _batch_id VARCHAR,
    _source_hash VARCHAR,
    _loaded_at TIMESTAMP,
    PRIMARY KEY (date, market_id, commodity_id, unit, pricetype)
)
"""


def connect(path: Path = config.WAREHOUSE_PATH) -> duckdb.DuckDBPyConnection:
    path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(path))
    con.execute("CREATE SCHEMA IF NOT EXISTS staging")
    for table in ("wfp_prices", "wfp_national_average"):
        con.execute(PRICE_TABLE_DDL.format(table=table))
    return con


def upsert(con: duckdb.DuckDBPyConnection, table: str, parquet: str, loaded_at: datetime) -> dict:
    """INSERT OR REPLACE: baris berkunci sama ditimpa, baris baru ditambahkan.

    Karena itu batch yang sama (atau batch yang tumpang tindih akibat lookback) boleh
    dimuat berulang kali tanpa menghasilkan duplikat.
    """
    cols = ", ".join(PRICE_COLUMNS)
    keys = "date, market_id, commodity_id, unit, pricetype"
    path = [Path(parquet).as_posix()]
    rows_batch = con.execute("SELECT count(*) FROM read_parquet(?)", path).fetchone()[0]
    before = con.execute(f"SELECT count(*) FROM staging.{table}").fetchone()[0]
    existing = con.execute(
        f"SELECT count(*) FROM staging.{table} JOIN read_parquet(?) USING ({keys})",
        path,
    ).fetchone()[0]
    con.execute(
        f"INSERT OR REPLACE INTO staging.{table} ({cols}, _loaded_at) "
        f"SELECT {cols}, ?::TIMESTAMP FROM read_parquet(?)",
        [loaded_at, *path],
    )
    after = con.execute(f"SELECT count(*) FROM staging.{table}").fetchone()[0]
    return {
        "rows_batch": rows_batch,
        "inserted": after - before,
        "replaced": existing,
        "total": after,
    }


def load_batch(
    clean_path: str | Path,
    national_path: str | Path,
    markets_path: str | Path,
    *,
    warehouse: Path = config.WAREHOUSE_PATH,
) -> dict:
    # _loaded_at disimpan sebagai waktu UTC tanpa zona. current_timestamp DuckDB akan dikonversi ke
    # zona waktu sesi (WIB di laptop, UTC di container), sehingga run CLI dan run Airflow yang
    # bergantian merusak filter incremental fct_harga (_loaded_at > max).
    loaded_at = datetime.now(timezone.utc).replace(tzinfo=None)
    con = connect(warehouse)
    try:
        con.execute("BEGIN TRANSACTION")
        prices = upsert(con, "wfp_prices", str(clean_path), loaded_at)
        national = upsert(con, "wfp_national_average", str(national_path), loaded_at)
        con.execute(
            "CREATE OR REPLACE TABLE staging.wfp_markets AS SELECT * FROM read_parquet(?)",
            [Path(markets_path).as_posix()],
        )
        max_date = con.execute("SELECT max(date) FROM staging.wfp_prices").fetchone()[0]
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    finally:
        con.close()
    result = {
        "prices": prices,
        "national": national,
        "max_date": max_date.isoformat() if max_date else None,
    }
    log.info(
        "Load: %d baris baru, %d ditimpa, total %d; tanggal terbaru %s",
        prices["inserted"],
        prices["replaced"],
        prices["total"],
        result["max_date"],
    )
    return result
