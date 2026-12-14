"""Ringkasan analitik dalam Markdown, ditulis ulang setiap run dari hasil EDA dan model."""

from __future__ import annotations

from pathlib import Path

from src import config
from src.analytics.common import nama_bulan, rupiah
from src.analytics.model import LABELS


def _table(rows: list[dict], columns: dict[str, str]) -> list[str]:
    lines = ["| " + " | ".join(columns.values()) + " |", "|" + "---|" * len(columns)]
    for row in rows:
        lines.append("| " + " | ".join(str(row[c]) for c in columns) + " |")
    return lines


def write_summary(eda: dict, model: dict, out_dir: Path = config.REPORTS_DIR) -> Path:
    lin = model["lineage"]
    chosen = model["model_dipakai"]
    level = model["cek_prakiraan_harga"]
    top = model["risiko_tertinggi"][0]
    lines = [
        "# Ringkasan analitik harga pangan",
        "",
        f"Dibuat {model['dibuat_pada']} dari `{lin['mart']}` (data sampai "
        f"{lin['bulan_terakhir']}, hash sumber {', '.join(h[:8] for h in lin['source_hash'])}).",
        "",
        "## Perubahan harga sejak Januari 2020",
        "",
        *_table(
            [
                {
                    **r,
                    "harga_awal": rupiah(r["harga_awal"]),
                    "harga_akhir": rupiah(r["harga_akhir"]),
                }
                for r in eda["perubahan_sejak_2020"]
            ],
            {
                "nama_komoditas": "Komoditas",
                "harga_awal": "Awal",
                "harga_akhir": "Akhir",
                "perubahan_pct": "Perubahan (%)",
            },
        ),
        "",
        "## Gejolak harga bulanan (sejak 2020)",
        "",
        *_table(
            eda["volatilitas"],
            {
                "nama_komoditas": "Komoditas",
                "volatilitas_median_pct": "Simpangan baku MoM (%)",
                "jumlah_lonjakan_20pct": "Lonjakan >= 20%",
            },
        ),
        "",
        "## Peringatan dini lonjakan harga bulan depan",
        "",
        f"Model dipakai: **{LABELS[chosen]}** (dipilih di periode validasi). "
        f"Average Precision di periode uji: "
        + ", ".join(f"{LABELS[k]} {v}" for k, v in model["ap_uji"].items())
        + f"; prevalensi lonjakan {model['prevalensi_uji']}.",
        "",
        f"Risiko tertinggi untuk {nama_bulan(_as_date(top['bulan_target']))}: "
        f"{top['nama_komoditas']} di {top['nama_provinsi']} (skor {top['risiko_lonjakan']}).",
        "",
        "## Evaluasi prediksi yang tersimpan dari run sebelumnya",
        "",
        *(
            _table(
                model["evaluasi_prediksi_tersimpan"],
                {
                    "bulan_dasar": "Bulan dasar",
                    "baris": "Baris",
                    "prevalensi": "Prevalensi",
                    "ap": "Average Precision",
                    "presisi10": "Presisi 10% teratas",
                },
            )
            if model["evaluasi_prediksi_tersimpan"]
            else ["Belum ada prediksi lama yang bulan targetnya sudah memiliki data."]
        ),
        "",
        "## Prakiraan level harga (pendamping)",
        "",
        f"MAPE naive {level['mape_total']['naive']}% vs HistGradientBoosting "
        f"{level['mape_total']['hgb']}%; HGB menang di {level['fold_menang_hgb']} dari 4 fold, "
        f"jadi yang dipakai: **{level['dipakai']}**.",
        "",
        "## Bulan tanpa data di sumber",
        "",
        *[
            f"- {g['nama_komoditas']}: {g['dari']} s.d. {g['sampai']} ({g['jumlah_bulan']} bulan)"
            for g in eda["bulan_kosong"]
        ],
        "",
    ]
    out = out_dir / "analytics" / "ringkasan_analitik.md"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("\n".join(lines), encoding="utf-8")
    return out


def _as_date(value):
    from datetime import date

    return value if hasattr(value, "month") else date.fromisoformat(str(value)[:10])
