import numpy as np
import polars as pl

from src.analytics import model


def test_frekuensi_musiman_dihaluskan_ke_rata_rata_komoditas():
    train = pl.DataFrame(
        {
            "admin1": ["A"] * 4 + ["B"] * 4,
            "commodity_key": [1] * 8,
            "bulan_target": [12] * 8,
            "lonjakan": [True, True, True, True, False, False, False, False],
        }
    )
    test = pl.DataFrame({"admin1": ["A", "C"], "commodity_key": [1, 1], "bulan_target": [12, 12]})
    score = model.seasonal_frequency(train, test)
    # A: (4 + 10 x 0,5) / (4 + 10); provinsi baru C jatuh ke rata-rata komoditas 0,5.
    assert np.allclose(score, [9 / 14, 0.5])


def test_aturan_pemilihan_butuh_menang_tiga_fold():
    def fold(hgb, musiman):
        return {"ap_hist_gradient_boosting": hgb, "ap_frekuensi_musiman": musiman}

    menang_tiga = [fold(0.5, 0.2), fold(0.4, 0.3), fold(0.3, 0.2), fold(0.1, 0.9)]
    menang_dua = [fold(0.9, 0.2), fold(0.9, 0.3), fold(0.1, 0.2), fold(0.1, 0.3)]
    assert model.choose(menang_tiga) == "frekuensi_musiman"  # rata-rata HGB tidak lebih tinggi
    assert model.choose(menang_tiga[:3] + [fold(0.2, 0.25)]) == "hist_gradient_boosting"
    assert model.choose(menang_dua) == "frekuensi_musiman"


def test_presisi_skor_teratas():
    y = np.array([1, 0, 1, 0, 0, 0, 0, 0, 0, 0])
    score = np.linspace(1, 0, 10)
    assert model.precision_top(y, score, share=0.2) == 0.5


def test_evaluasi_prediksi_tersimpan_dicocokkan_dengan_bulan_target(tmp_path):
    import duckdb

    from src.analytics.model import evaluate_snapshots

    db = tmp_path / "wh.duckdb"
    assert evaluate_snapshots(db) == []  # belum ada prediksi tersimpan
    with duckdb.connect(str(db)) as con:
        con.execute("create schema analytics")
        con.execute(
            "create table analytics.risiko_lonjakan as select * from (values "
            "('A', 1, date '2026-06-01', date '2026-07-01', 0.9), "
            "('B', 1, date '2026-06-01', date '2026-07-01', 0.1), "
            "('A', 1, date '2026-11-01', date '2026-12-01', 0.5)"
            ") t(admin1, commodity_key, bulan_dasar, bulan_target, risiko_lonjakan)"
        )
        con.execute(
            "create table main.mart_harga_bulanan_provinsi as select * from (values "
            "('A', 1, date '2026-07-01', 25.0), ('B', 1, date '2026-07-01', 2.0)"
            ") t(admin1, commodity_key, month_date, perubahan_mom_pct)"
        )
    rows = evaluate_snapshots(db)
    # Prediksi bulan dasar 2026-11 belum punya data aktual, jadi tidak dinilai.
    assert [r["bulan_dasar"].isoformat() for r in rows] == ["2026-06-01"]
    assert rows[0]["baris"] == 2 and rows[0]["prevalensi"] == 0.5 and rows[0]["ap"] == 1.0
