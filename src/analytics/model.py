"""Keluaran analitik utama: peringatan dini risiko lonjakan harga bulan depan.

Aturan ditulis sebelum periode uji dibuka:
- Lonjakan = harga median provinsi bulan depan naik >= 10% (sekitar 10% observasi).
- Metrik utama Average Precision (PR-AUC); pendamping: presisi 10% skor teratas.
- Kandidat: base rate, frekuensi musiman (provinsi x komoditas x bulan kalender,
  dihaluskan ke rata-rata komoditas dengan bobot m=10), dan HistGradientBoosting.
- Pemilihan di periode validasi (12 bulan target sebelum periode uji, 4 fold x 3 bulan):
  HGB dipakai hanya bila AP rata-ratanya lebih tinggi daripada frekuensi musiman DAN
  menang di >= 3 dari 4 fold; selain itu frekuensi musiman yang lebih sederhana dipakai.
- Periode uji (12 bulan target terakhir) hanya dipakai untuk melaporkan.
Pendamping: prakiraan harga langsung (regresi) dibandingkan naive di periode uji.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import matplotlib.pyplot as plt
import numpy as np
import polars as pl
from sklearn.ensemble import HistGradientBoostingClassifier, HistGradientBoostingRegressor
from sklearn.metrics import average_precision_score

from src import config
from src.analytics.common import (
    ACCENT,
    MUTED,
    TEXT,
    TEXT_2,
    lineage,
    nama_bulan,
    save,
    style_axes,
)
from src.analytics.features import CATEGORICAL, FEATURES, KEY, build_dataset, to_matrix

log = logging.getLogger(__name__)
N_FOLDS, FOLD_MONTHS, SEED, PRIOR_WEIGHT = 4, 3, 42, 10
CANDIDATES = ("base_rate", "frekuensi_musiman", "hist_gradient_boosting")
LABELS = {
    "base_rate": "Base rate (tebakan rata-rata)",
    "frekuensi_musiman": "Frekuensi musiman",
    "hist_gradient_boosting": "HistGradientBoosting",
}


def shift(month, months: int):
    return pl.select(pl.lit(month).dt.offset_by(f"{months}mo")).item()


def period_folds(df: pl.DataFrame, offset_months: int) -> list[tuple]:
    """Empat rentang (awal, akhir) bulan target; offset 12 = periode validasi."""
    last = df.filter(pl.col("y").is_not_null())["target_month"].max()
    first = shift(last, -(N_FOLDS * FOLD_MONTHS - 1) - offset_months)
    return [
        (shift(first, i * FOLD_MONTHS), shift(first, (i + 1) * FOLD_MONTHS)) for i in range(N_FOLDS)
    ]


def seasonal_frequency(train: pl.DataFrame, test: pl.DataFrame) -> np.ndarray:
    """(lonjakan provinsi + m x frekuensi komoditas) / (jumlah observasi provinsi + m)."""
    overall = train["lonjakan"].mean()
    per_komoditas = train.group_by("commodity_key", "bulan_target").agg(
        pl.col("lonjakan").mean().alias("p_c")
    )
    per_provinsi = train.group_by(*KEY, "bulan_target").agg(
        pl.col("lonjakan").sum().alias("k"), pl.len().alias("n")
    )
    joined = (
        test.join(per_komoditas, on=["commodity_key", "bulan_target"], how="left")
        .join(per_provinsi, on=KEY + ["bulan_target"], how="left")
        .with_columns(
            pl.col("p_c").fill_null(overall), pl.col("k").fill_null(0), pl.col("n").fill_null(0)
        )
    )
    m = PRIOR_WEIGHT
    return ((joined["k"] + m * joined["p_c"]) / (joined["n"] + m)).to_numpy()


def categorical_index() -> list[int]:
    return [FEATURES.index(c) for c in CATEGORICAL]


def score_candidates(train: pl.DataFrame, test: pl.DataFrame) -> dict[str, np.ndarray]:
    classifier = HistGradientBoostingClassifier(
        learning_rate=0.05,
        max_iter=300,
        min_samples_leaf=40,
        l2_regularization=1.0,
        categorical_features=categorical_index(),
        random_state=SEED,
    ).fit(to_matrix(train), train["lonjakan"].to_numpy())
    return {
        "base_rate": np.full(test.height, train["lonjakan"].mean()),
        "frekuensi_musiman": seasonal_frequency(train, test),
        "hist_gradient_boosting": classifier.predict_proba(to_matrix(test))[:, 1],
    }


def precision_top(y: np.ndarray, score: np.ndarray, share: float = 0.10) -> float:
    k = max(1, int(round(share * len(y))))
    return float(y[np.argsort(-score, kind="stable")[:k]].mean())


def evaluate(df: pl.DataFrame, offset_months: int) -> list[dict]:
    labeled = df.filter(pl.col("y").is_not_null())
    rows = []
    for i, (start, end) in enumerate(period_folds(df, offset_months), 1):
        train = labeled.filter(pl.col("target_month") < start)
        test = labeled.filter((pl.col("target_month") >= start) & (pl.col("target_month") < end))
        y = test["lonjakan"].to_numpy().astype(int)
        row = {
            "fold": i,
            "bulan_target": f"{start:%Y-%m} s.d. {shift(end, -1):%Y-%m}",
            "baris_latih": train.height,
            "baris_uji": test.height,
            "prevalensi": round(float(y.mean()), 3),
        }
        for name, score in score_candidates(train, test).items():
            row[f"ap_{name}"] = round(float(average_precision_score(y, score)), 3)
            row[f"presisi10_{name}"] = round(precision_top(y, score), 3)
        rows.append(row)
    return rows


def choose(validation: list[dict]) -> str:
    hgb = [f["ap_hist_gradient_boosting"] for f in validation]
    musiman = [f["ap_frekuensi_musiman"] for f in validation]
    wins = sum(h > s for h, s in zip(hgb, musiman))
    if np.mean(hgb) > np.mean(musiman) and wins >= 3:
        return "hist_gradient_boosting"
    return "frekuensi_musiman"


def mean_metric(rows: list[dict], prefix: str) -> dict:
    return {c: round(float(np.mean([r[f"{prefix}_{c}"] for r in rows])), 3) for c in CANDIDATES}


def level_forecast_check(df: pl.DataFrame) -> dict:
    """Pendamping: apakah harga bulan depan bisa ditebak lebih baik dari harga bulan ini?

    Aturan adopsinya sama dengan rencana awal: HGB dipakai bila MAPE totalnya lebih
    rendah dari naive dan menang di >= 3 dari 4 fold periode uji.
    """
    labeled = df.filter(pl.col("y").is_not_null())
    rows = []
    for i, (start, end) in enumerate(period_folds(df, 0), 1):
        train = labeled.filter(pl.col("target_month") < start)
        test = labeled.filter((pl.col("target_month") >= start) & (pl.col("target_month") < end))
        model = HistGradientBoostingRegressor(
            loss="absolute_error",
            learning_rate=0.05,
            max_iter=300,
            min_samples_leaf=40,
            l2_regularization=1.0,
            categorical_features=categorical_index(),
            random_state=SEED,
        ).fit(to_matrix(train), train["y"].to_numpy())
        price, actual = test["harga"].to_numpy(), test["p_next"].to_numpy()
        guess = price * np.exp(model.predict(to_matrix(test)))
        rows.append(
            {
                "fold": i,
                "baris_uji": test.height,
                "mape_naive": round(float(np.mean(np.abs(price - actual) / actual) * 100), 3),
                "mape_hgb": round(float(np.mean(np.abs(guess - actual) / actual) * 100), 3),
            }
        )
    weights = [r["baris_uji"] for r in rows]
    total = {
        name: round(float(np.average([r[f"mape_{name}"] for r in rows], weights=weights)), 3)
        for name in ("naive", "hgb")
    }
    wins = sum(r["mape_hgb"] < r["mape_naive"] for r in rows)
    return {
        "fold": rows,
        "mape_total": total,
        "fold_menang_hgb": wins,
        "dipakai": "hgb" if total["hgb"] < total["naive"] and wins >= 3 else "naive",
    }


def score_next_month(df: pl.DataFrame, chosen: str) -> pl.DataFrame:
    labeled = df.filter(pl.col("y").is_not_null())
    latest = df.filter(pl.col("month_date") == df["month_date"].max())
    score = score_candidates(labeled, latest)[chosen]
    return (
        latest.select(
            "admin1",
            "nama_provinsi",
            "commodity_key",
            "nama_komoditas",
            pl.col("month_date").alias("bulan_dasar"),
            pl.col("target_month").alias("bulan_target"),
            pl.col("harga").alias("harga_terakhir"),
        )
        .with_columns(pl.Series("risiko_lonjakan", score.round(4)))
        .sort("risiko_lonjakan", descending=True)
    )


def evaluate_snapshots(warehouse: Path) -> list[dict]:
    """Uji masa depan sungguhan: skor yang disimpan run sebelumnya dibandingkan dengan
    perubahan harga yang baru masuk pada run berikutnya."""
    if not Path(warehouse).exists():
        return []
    with duckdb.connect(str(warehouse), read_only=True) as con:
        # fetchall() menghabiskan hasil, syarat DuckDB 2 sebelum query berikutnya.
        exists = con.execute(
            "select count(*) from information_schema.tables "
            "where table_schema = 'analytics' and table_name = 'risiko_lonjakan'"
        ).fetchall()[0][0]
        if not exists:
            return []
        df = con.sql("""
            select r.bulan_dasar, r.risiko_lonjakan, a.perubahan_mom_pct >= 10 as lonjakan
            from analytics.risiko_lonjakan r
            join main.mart_harga_bulanan_provinsi a
              on a.admin1 = r.admin1 and a.commodity_key = r.commodity_key
             and a.month_date = r.bulan_target
            where a.perubahan_mom_pct is not null
            """).pl()
    rows = []
    for (base,), part in df.group_by("bulan_dasar", maintain_order=True):
        y = part["lonjakan"].to_numpy().astype(int)
        score = part["risiko_lonjakan"].to_numpy()
        rows.append(
            {
                "bulan_dasar": base,
                "baris": part.height,
                "prevalensi": round(float(y.mean()), 3),
                "ap": round(float(average_precision_score(y, score)), 3) if y.any() else None,
                "presisi10": round(precision_top(y, score), 3),
            }
        )
    return sorted(rows, key=lambda r: r["bulan_dasar"])


def save_to_warehouse(
    scores: pl.DataFrame, evaluation: pl.DataFrame, chosen: str, warehouse: Path
) -> None:
    """Simpan ke skema analytics; menjalankan ulang untuk bulan dasar yang sama menimpa."""
    base_month = scores["bulan_dasar"].max()
    frames = {
        "risiko_lonjakan": scores.with_columns(pl.lit(chosen).alias("model")),
        "evaluasi_model": evaluation.with_columns(
            pl.lit(base_month).alias("bulan_dasar"), pl.lit(chosen).alias("model_dipakai")
        ),
    }
    with duckdb.connect(str(warehouse)) as con:
        con.execute("CREATE SCHEMA IF NOT EXISTS analytics")
        for table, frame in frames.items():
            con.register("frame", frame.to_arrow())
            con.execute(
                f"CREATE TABLE IF NOT EXISTS analytics.{table} AS "
                "SELECT * FROM frame WHERE false"
            )
            con.execute(f"DELETE FROM analytics.{table} WHERE bulan_dasar = ?", [base_month])
            con.execute(f"INSERT INTO analytics.{table} SELECT * FROM frame")
            con.unregister("frame")


def plot_evaluation(test_ap: dict, prevalence: float, chosen: str, path: Path) -> str:
    items = sorted(test_ap.items(), key=lambda kv: kv[1])
    fig, ax = plt.subplots(figsize=(7, 2.8))
    colors = [ACCENT if name == chosen else MUTED for name, _ in items]
    bars = ax.barh([LABELS[n] for n, _ in items], [v for _, v in items], color=colors, height=0.55)
    ax.bar_label(bars, fmt="%.3f", fontsize=8, color=TEXT, padding=3)
    style_axes(ax)
    ax.grid(axis="x", color="#e5e5e5")
    ax.grid(axis="y", visible=False)
    ax.set_xlabel(
        f"Average Precision di periode uji (prevalensi lonjakan {prevalence:.1%})",
        fontsize=8,
        color=TEXT_2,
    )
    lift = test_ap[chosen] / prevalence
    rival = max((n for n in CANDIDATES if n != chosen), key=lambda n: test_ap[n])
    if abs(test_ap[chosen] - test_ap[rival]) < 0.02:
        title = (
            f"{LABELS[chosen]} (dipilih di validasi) setara {LABELS[rival].lower()}: "
            f"sekitar {lift:.0f}x tebakan acak"
        )
    else:
        title = f"{LABELS[chosen]} mengenali lonjakan {lift:.1f}x lebih baik dari tebakan acak"
    ax.set_title(title, loc="left", fontsize=10, color=TEXT)
    fig.tight_layout()
    return save(fig, path)


def plot_top_risk(scores: pl.DataFrame, path: Path, n: int = 15) -> str:
    top = scores.head(n).reverse()
    labels = [f"{r['nama_komoditas']} - {r['nama_provinsi']}" for r in top.iter_rows(named=True)]
    fig, ax = plt.subplots(figsize=(7.5, 5))
    bars = ax.barh(labels, top["risiko_lonjakan"] * 100, color=ACCENT, height=0.6)
    ax.bar_label(bars, fmt="%.0f", fontsize=8, color=TEXT, padding=3)
    style_axes(ax)
    ax.grid(axis="x", color="#e5e5e5")
    ax.grid(axis="y", visible=False)
    month = scores["bulan_target"].max()
    ax.set_xlabel(
        "Skor risiko harga naik >= 10% dari bulan sebelumnya (0-100, skor urutan, "
        "bukan peluang terkalibrasi)",
        fontsize=8,
        color=TEXT_2,
    )
    ax.set_title(
        (
            f"Cabai dan bawang merah paling berisiko melonjak pada {nama_bulan(month)}"
            if top["nama_komoditas"].str.contains("Cabai|Bawang merah").all()
            else f"{n} pasangan provinsi-komoditas paling berisiko pada {nama_bulan(month)}"
        ),
        loc="left",
        fontsize=10,
        color=TEXT,
    )
    fig.tight_layout()
    return save(fig, path)


def run_model(warehouse: Path = config.WAREHOUSE_PATH, out_dir: Path = config.REPORTS_DIR) -> dict:
    df = build_dataset(warehouse)
    snapshots = evaluate_snapshots(warehouse)
    validation = evaluate(df, offset_months=12)
    chosen = choose(validation)
    test = evaluate(df, offset_months=0)
    test_ap = mean_metric(test, "ap")
    prevalence = float(np.mean([f["prevalensi"] for f in test]))
    scores = score_next_month(df, chosen)
    evaluation = pl.concat(
        [
            pl.DataFrame(validation).with_columns(pl.lit("validasi").alias("periode")),
            pl.DataFrame(test).with_columns(pl.lit("uji").alias("periode")),
        ]
    )
    save_to_warehouse(scores, evaluation, chosen, warehouse)
    result = {
        "dibuat_pada": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "lineage": lineage(warehouse),
        "baris_dataset": df.height,
        "baris_berlabel": df.filter(pl.col("y").is_not_null()).height,
        "model_dipakai": chosen,
        "ap_validasi": mean_metric(validation, "ap"),
        "ap_uji": test_ap,
        "presisi10_uji": mean_metric(test, "presisi10"),
        "prevalensi_uji": round(prevalence, 3),
        "fold_validasi": validation,
        "fold_uji": test,
        "cek_prakiraan_harga": level_forecast_check(df),
        "evaluasi_prediksi_tersimpan": snapshots,
        "risiko_tertinggi": scores.head(15).to_dicts(),
        "grafik": [
            plot_evaluation(
                test_ap, prevalence, chosen, out_dir / "figures" / "evaluasi_model.png"
            ),
            plot_top_risk(scores, out_dir / "figures" / "risiko_lonjakan.png"),
        ],
    }
    out = out_dir / "analytics" / "model_metrics.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    log.info("Model dipakai: %s; AP uji %s", chosen, test_ap)
    return result
