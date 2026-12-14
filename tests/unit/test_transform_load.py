from datetime import date, datetime, timezone

import duckdb
import polars as pl

from src.modeling import load
from src.modeling.load import load_batch
from src.transformation.clean import flag_outliers


def test_outlier_ditandai_bukan_dihapus():
    lf = pl.LazyFrame(
        {
            "commodity_id": [1, 1, 1, 1],
            "date": [date(2026, 1, 15)] * 4,
            "price": [100.0, 110.0, 90.0, 1000.0],
        }
    )
    out = flag_outliers(lf).collect()
    assert out.height == 4
    assert out["is_outlier"].to_list() == [False, False, False, True]


def test_transformasi_memisahkan_nasional_dan_menjaga_jumlah_baris(clean_batch):
    stats, _ = clean_batch
    assert stats["rows_market"] == 5 and stats["rows_national"] == 1
    assert stats["markets_not_in_registry"] == 0
    clean = pl.read_parquet(stats["clean_path"])
    assert "Pasar  Banyuwangi" not in clean["market"].to_list()  # spasi ganda dirapikan
    assert clean["month"].min() == date(2026, 1, 1)


def test_load_idempoten(tmp_path, clean_batch):
    stats, markets = clean_batch
    warehouse = tmp_path / "wh.duckdb"
    args = (stats["clean_path"], stats["national_path"], markets)
    first = load_batch(*args, warehouse=warehouse)
    second = load_batch(*args, warehouse=warehouse)
    assert first["prices"]["inserted"] == 5
    assert second["prices"] == {"rows_batch": 5, "inserted": 0, "replaced": 5, "total": 5}
    with duckdb.connect(str(warehouse), read_only=True) as con:
        assert con.execute("select count(*) from staging.wfp_national_average").fetchone() == (1,)


def test_loaded_at_utc_walau_zona_waktu_sesi_wib(tmp_path, clean_batch, monkeypatch):
    # Laptop berzona WIB, container UTC. _loaded_at harus UTC di keduanya agar filter
    # incremental fct_harga (_loaded_at > max) benar saat run CLI dan Airflow bergantian.
    connect_asli = load.connect

    def connect_wib(path):
        con = connect_asli(path)
        con.execute("SET TimeZone = 'Asia/Jakarta'")
        return con

    monkeypatch.setattr(load, "connect", connect_wib)
    stats, markets = clean_batch
    warehouse = tmp_path / "wh.duckdb"
    sebelum = datetime.now(timezone.utc).replace(tzinfo=None)
    load_batch(stats["clean_path"], stats["national_path"], markets, warehouse=warehouse)
    sesudah = datetime.now(timezone.utc).replace(tzinfo=None)
    with duckdb.connect(str(warehouse), read_only=True) as con:
        nilai = con.execute(
            "select distinct _loaded_at from staging.wfp_prices"
            " union select distinct _loaded_at from staging.wfp_national_average"
        ).fetchall()
    assert len(nilai) == 1
    assert sebelum <= nilai[0][0] <= sesudah
