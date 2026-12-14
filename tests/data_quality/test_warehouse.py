"""Pemeriksaan kualitas data di warehouse hasil run terakhir (melengkapi test dbt).

Dijalankan setelah pipeline (lokal atau di CI pada data sampel); dilewati bila warehouse
belum ada.
"""

import duckdb
import polars as pl
import pytest

from src import config
from src.validation.contract import REQUIRED_COLUMNS

if not config.WAREHOUSE_PATH.exists():
    pytest.skip("warehouse belum dibangun", allow_module_level=True)


@pytest.fixture(scope="module")
def con():
    with duckdb.connect(str(config.WAREHOUSE_PATH), read_only=True) as connection:
        yield connection


def one(con, sql):
    return con.execute(sql).fetchone()[0]


def test_kunci_staging_unik(con):
    dup = one(
        con,
        "select count(*) from (select 1 from staging.wfp_prices "
        "group by date, market_id, commodity_id, unit, pricetype having count(*) > 1)",
    )
    assert dup == 0


def test_fakta_sama_dengan_staging(con):
    assert one(con, "select count(*) from main.fct_harga") == one(
        con, "select count(*) from staging.wfp_prices"
    )


def test_mart_konsisten_dengan_fakta(con):
    """Median di mart harus sama dengan median yang dihitung ulang dari tabel fakta."""
    diff = one(
        con,
        """
        with ulang as (
            select d.month_date, p.admin1, f.commodity_key, median(f.price_idr) as harga
            from main.fct_harga f
            join main.dim_date d using (date_key)
            join main.dim_market m using (market_key)
            join main.dim_province p using (province_key)
            join main.dim_commodity c using (commodity_key)
            where c.seri_utama and not f.is_outlier
            group by all
        )
        select count(*) from main.mart_harga_bulanan_provinsi mart
        join ulang using (month_date, admin1, commodity_key)
        where abs(mart.harga_median - ulang.harga) > 0.01
        """,
    )
    assert diff == 0


def test_tidak_ada_baris_simulasi_di_warehouse(con):
    assert one(con, "select count(*) from staging.wfp_prices where _source_hash = 'simulasi'") == 0


def test_berkas_karantina_berformat_kontrak():
    files = sorted(config.QUARANTINE_DIR.glob("batch_id=*/rejected_*.csv"))
    if not files:
        pytest.skip("belum ada berkas karantina")
    for path in files:
        df = pl.read_csv(path, infer_schema=False)
        assert df.columns == [*REQUIRED_COLUMNS, "_reasons", "_batch_id", "_rejected_at"]
        assert df["_reasons"].null_count() == 0
