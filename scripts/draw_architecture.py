"""Gambar diagram arsitektur dan aliran data ke docs/architecture.png.

python scripts/draw_architecture.py
"""

from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyBboxPatch  # noqa: E402

OUT = Path(__file__).resolve().parents[1] / "docs" / "architecture.png"
TEXT, TEXT_2 = "#191919", "#666666"
BLUE, BLUE_FILL = "#257de0", "#eef5fd"
ORANGE, ORANGE_FILL = "#f47230", "#fef1ea"
GRAY, GRAY_FILL = "#9c9c9c", "#f5f5f5"


def box(ax, x, y, w, h, title, body, edge=BLUE, fill=BLUE_FILL):
    ax.add_patch(
        FancyBboxPatch(
            (x, y),
            w,
            h,
            boxstyle="round,pad=0.02,rounding_size=0.08",
            linewidth=1.4,
            edgecolor=edge,
            facecolor=fill,
        )
    )
    ax.text(x + w / 2, y + h - 0.16, title, ha="center", va="top", fontsize=9.5, weight="bold")
    ax.text(
        x + w / 2,
        y + h - 0.5,
        body,
        ha="center",
        va="top",
        fontsize=7.6,
        color=TEXT_2,
        linespacing=1.35,
    )


def arrow(ax, x1, y1, x2, y2, color=TEXT_2, label=None):
    ax.annotate(
        "",
        xy=(x2, y2),
        xytext=(x1, y1),
        arrowprops=dict(arrowstyle="-|>", color=color, lw=1.3, shrinkA=2, shrinkB=2),
    )
    if label:
        ax.text((x1 + x2) / 2, (y1 + y2) / 2 + 0.1, label, ha="center", fontsize=7, color=color)


def band(ax, y, h, title, body):
    ax.add_patch(
        FancyBboxPatch(
            (0.2, y),
            17.6,
            h,
            boxstyle="round,pad=0.02,rounding_size=0.08",
            linewidth=1,
            edgecolor=GRAY,
            facecolor=GRAY_FILL,
        )
    )
    ax.text(0.4, y + h / 2, title, va="center", fontsize=9.5, weight="bold", color=TEXT)
    ax.text(3.4, y + h / 2, body, va="center", fontsize=7.8, color=TEXT_2)


def main() -> None:
    fig, ax = plt.subplots(figsize=(15, 8.2))
    ax.set_xlim(0, 18)
    ax.set_ylim(0, 10)
    ax.axis("off")

    ax.text(0.2, 9.75, "Arsitektur pipeline harga pangan Indonesia (batch ELT)", fontsize=13)
    ax.text(
        0.2,
        9.4,
        "Sumber WFP via HDX diproses mingguan oleh Airflow; setiap lapisan disimpan agar bisa "
        "ditelusuri dan dijalankan ulang tanpa duplikasi.",
        fontsize=8.5,
        color=TEXT_2,
    )

    band(
        ax,
        8.2,
        0.8,
        "Orkestrasi",
        "Airflow 3.4 (LocalExecutor, Docker Compose): DAG harga_pangan_pipeline, 8 task, "
        "Senin 06.00 WIB + trigger manual (max_date, simulate_failure), retry 1x",
    )

    w, h, y = 1.95, 2.0, 5.0
    xs = [0.2 + i * 2.2 for i in range(8)]
    storage = {"Sumber", "Raw"}
    steps = [
        ("Sumber", "HDX CKAN API\nWFP Food Prices\nIndonesia\n347 ribu baris\nCC BY-IGO"),
        (
            "Ingest",
            "retry + backoff\nRetry-After, timeout\ncek MD5 dan ukuran\n"
            "watermark +\nlookback 62 hari",
        ),
        ("Raw", "Parquet per batch\nsemua kolom teks\n_batch_id\n_source_hash\n_ingested_at"),
        (
            "Validasi",
            "kontrak Pydantic v2\ntipe, wajib, rentang\nduplikat kunci\n"
            "fail-fast bila\nditolak > 1%",
        ),
        (
            "Transformasi",
            "Polars lazy\njoin registri pasar\nstandardisasi teks\nflag outlier\n(rasio median)",
        ),
        (
            "Load",
            "DuckDB staging\nINSERT OR REPLACE\nper kunci alami\ndalam transaksi\n(idempoten)",
        ),
        (
            "dbt",
            "star + snowflake\nfct incremental\nmart bulanan\n41 node lolos\n-> watermark",
        ),
        (
            "Analitik",
            "EDA + grafik\nmodel risiko\nlonjakan harga\nskema analytics\njejak hash/batch",
        ),
    ]
    for (title, body), x in zip(steps, xs):
        if title in storage:
            box(ax, x, y, w, h, title, body, edge=GRAY, fill=GRAY_FILL)
        else:
            box(ax, x, y, w, h, title, body)
    for x in xs[:-1]:
        arrow(ax, x + w, y + h / 2, x + 2.2, y + h / 2)

    # Airflow menjalankan setiap kotak proses (biru); kotak abu-abu adalah data.
    ax.plot([xs[1] + w / 2, xs[7] + w / 2], [7.75, 7.75], color=GRAY, lw=1.2)
    ax.plot([xs[4] + w / 2, xs[4] + w / 2], [8.2, 7.75], color=GRAY, lw=1.2)
    for (title, _), x in zip(steps, xs):
        if title not in storage:
            arrow(ax, x + w / 2, 7.75, x + w / 2, y + h, color=GRAY)

    # Karantina bercabang dari validasi.
    qx = xs[3]
    box(
        ax,
        qx,
        2.55,
        w,
        1.45,
        "Karantina",
        "CSV per run\nalasan per baris\nringkasan per kolom",
        edge=ORANGE,
        fill=ORANGE_FILL,
    )
    arrow(ax, qx + w / 2, y, qx + w / 2, 2.55 + 1.45, color=ORANGE)
    ax.text(qx + w / 2 + 0.1, 4.45, "baris ditolak", fontsize=7.5, color=ORANGE)

    band(
        ax,
        1.0,
        0.8,
        "Monitoring",
        "metrik per tahap (JSONL) -> check_health: kesegaran data, rasio karantina, "
        "failure rate, durasi -> alert Discord (webhook dari .env) atau log",
    )
    band(
        ax,
        0.05,
        0.8,
        "CI/CD",
        "push/PR -> GitHub Actions: black, flake8, pytest, pipeline sampel + dbt build, "
        "docker build, uji DAG -> deploy: git checkout <ref> + docker compose up --build",
    )
    arrow(ax, xs[7] + w / 2, y, xs[7] + w / 2, 1.8, color=GRAY)
    ax.text(xs[7] + w / 2 - 0.1, 3.4, "check_health", fontsize=7.5, color=TEXT_2, ha="right")

    OUT.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(OUT, dpi=150, bbox_inches="tight", facecolor="white")
    print(f"Diagram disimpan: {OUT}")


if __name__ == "__main__":
    main()
