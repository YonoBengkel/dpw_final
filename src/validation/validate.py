"""Tahap validasi: terapkan kontrak ke batch mentah, pisahkan baris valid dan karantina."""

from __future__ import annotations

import json
import logging
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import polars as pl
from pydantic import ValidationError

from src import config
from src.validation.contract import NATURAL_KEY, REQUIRED_COLUMNS, PriceRecord

log = logging.getLogger(__name__)
DUPLICATE_REASON = "kunci alami: duplikat dalam batch"


class DataContractError(RuntimeError):
    """Batch melanggar kontrak di tingkat batch (kolom hilang atau rasio tolak tinggi)."""


def format_errors(exc: ValidationError) -> str:
    """Ringkas error Pydantic menjadi 'kolom: pesan; kolom: pesan'."""
    parts = []
    for err in exc.errors():
        field = ".".join(str(x) for x in err["loc"]) or "baris"
        parts.append(f"{field}: {err['msg']}")
    return "; ".join(parts)


def check_records(df: pl.DataFrame) -> list[str | None]:
    """Alasan penolakan per baris (None bila baris lolos kontrak)."""
    reasons: list[str | None] = []
    for row in df.select(REQUIRED_COLUMNS).iter_rows(named=True):
        try:
            PriceRecord.model_validate(row)
            reasons.append(None)
        except ValidationError as exc:
            reasons.append(format_errors(exc))
    return reasons


def cast_valid(df: pl.DataFrame) -> pl.DataFrame:
    """Ubah baris yang sudah lolos kontrak ke tipe data yang benar."""
    text = ["admin1", "admin2", "market", "category", "commodity", "unit"]
    return df.select(
        pl.col("date").str.to_date("%Y-%m-%d"),
        *[pl.col(c).str.strip_chars() for c in text],
        pl.col("market_id").cast(pl.Int32),
        pl.col("commodity_id").cast(pl.Int32),
        pl.col("latitude").cast(pl.Float64),
        pl.col("longitude").cast(pl.Float64),
        pl.col("priceflag"),
        pl.col("pricetype"),
        pl.col("currency"),
        pl.col("price").cast(pl.Float64),
        pl.col("usdprice").cast(pl.Float64),
        pl.col("_batch_id"),
        pl.col("_source_hash"),
    )


def validate_batch(
    raw_path: str | Path,
    batch_id: str,
    *,
    validated_dir: Path = config.VALIDATED_DIR,
    quarantine_dir: Path = config.QUARANTINE_DIR,
    max_reject_ratio: float = config.MAX_REJECT_RATIO,
    extra_rows: Path | None = None,
) -> dict:
    df = pl.read_parquet(raw_path)
    if extra_rows is not None:
        # Simulasi kegagalan: sisipkan baris rusak dari berkas uji (bukan bagian dataset).
        bad = pl.read_csv(extra_rows, infer_schema=False).with_columns(
            pl.lit(batch_id).alias("_batch_id"), pl.lit("simulasi").alias("_source_hash")
        )
        df = pl.concat([df, bad], how="diagonal_relaxed")
        log.warning("Simulasi: %d baris rusak disisipkan dari %s", bad.height, extra_rows)

    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise DataContractError(f"Kolom wajib hilang: {missing}")

    df = df.with_columns(pl.Series("_reasons", check_records(df), dtype=pl.String))
    passed = df.filter(pl.col("_reasons").is_null()).with_columns(
        pl.struct(NATURAL_KEY).is_first_distinct().alias("_first")
    )
    duplicates = passed.filter(~pl.col("_first")).with_columns(
        pl.lit(DUPLICATE_REASON).alias("_reasons")
    )
    valid = passed.filter(pl.col("_first"))
    rejected = pl.concat(
        [df.filter(pl.col("_reasons").is_not_null()), duplicates.drop("_first")],
        how="diagonal_relaxed",
    )

    valid_out = validated_dir / f"batch_id={batch_id}" / "part-0.parquet"
    valid_out.parent.mkdir(parents=True, exist_ok=True)
    cast_valid(valid).write_parquet(valid_out)

    q_dir = quarantine_dir / f"batch_id={batch_id}"
    q_dir.mkdir(parents=True, exist_ok=True)
    now = datetime.now(timezone.utc)
    rejected_out = None
    if rejected.height:
        # Satu berkas per run (bercap waktu): run ulang batch yang sama tidak menimpa
        # bukti karantina sebelumnya.
        rejected_out = q_dir / f"rejected_{now:%Y%m%dT%H%M%S}.csv"
        rejected.with_columns(
            pl.lit(now.isoformat(timespec="seconds")).alias("_rejected_at")
        ).select([*REQUIRED_COLUMNS, "_reasons", "_batch_id", "_rejected_at"]).write_csv(
            rejected_out
        )
    reason_counts = Counter(
        part.split(":")[0].strip()
        for text in rejected["_reasons"].to_list()
        for part in text.split(";")
    )
    rows_in = df.height
    ratio = rejected.height / rows_in if rows_in else 0.0
    summary = {
        "batch_id": batch_id,
        "rows_in": rows_in,
        "rows_valid": valid.height,
        "rows_rejected": rejected.height,
        "reject_ratio": round(ratio, 6),
        "rejected_by_field": dict(reason_counts.most_common()),
        "validated_path": str(valid_out),
        "quarantine_path": str(rejected_out) if rejected_out else None,
    }
    (q_dir / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    log.info(
        "Validasi %s: %d valid, %d dikarantina (%.4f%%)",
        batch_id,
        valid.height,
        rejected.height,
        ratio * 100,
    )
    if ratio > max_reject_ratio:
        raise DataContractError(
            f"Rasio baris ditolak {ratio:.2%} melebihi batas {max_reject_ratio:.2%}; "
            f"periksa {rejected_out}"
        )
    return summary
