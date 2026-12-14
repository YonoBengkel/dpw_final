"""Tahap ingestion: ambil sumber, lalu simpan batch mentah inkremental sebagai Parquet."""

from __future__ import annotations

import logging
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import polars as pl
import requests

from src import config
from src.ingestion.hdx import download_resource, fetch_package, md5_of, pick_resource
from src.ingestion.state import load_state

log = logging.getLogger(__name__)
USER_AGENT = "pipeline-harga-pangan/1.0 (proyek kuliah)"


def make_batch_id(source_hash: str, since: date | None, max_date: date | None) -> str:
    """ID batch deterministik: input yang sama selalu menulis ke folder yang sama."""
    start = since.isoformat() if since else "awal"
    end = max_date.isoformat() if max_date else "terbaru"
    return f"{source_hash[:8]}_{start}_{end}"


def write_raw_batch(
    prices_csv: Path,
    markets_csv: Path,
    raw_dir: Path,
    source_hash: str,
    since: date | None,
    max_date: date | None,
) -> dict:
    """Simpan baris yang lebih baru dari `since` (dan paling lambat `max_date`).

    Semua kolom tetap teks apa adanya: lapisan raw tidak mengubah isi sumber, jadi
    pemeriksaan tipe dikerjakan tahap validasi.
    """
    df = pl.read_csv(prices_csv, infer_schema=False)
    # Sebagian berkas HDX menyertakan baris tag HXL (#date, #adm1+name, ...).
    df = df.filter(~pl.col("date").str.starts_with("#"))
    rows_source = df.height
    if since is not None:
        df = df.filter(pl.col("date") > since.isoformat())
    if max_date is not None:
        df = df.filter(pl.col("date") <= max_date.isoformat())

    batch_id = make_batch_id(source_hash, since, max_date)
    out = raw_dir / "prices" / f"batch_id={batch_id}" / "part-0.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    df.with_columns(
        pl.lit(batch_id).alias("_batch_id"),
        pl.lit(source_hash).alias("_source_hash"),
        pl.lit(datetime.now(timezone.utc).isoformat(timespec="seconds")).alias("_ingested_at"),
    ).write_parquet(out)

    markets_out = raw_dir / "markets" / "markets.parquet"
    markets_out.parent.mkdir(parents=True, exist_ok=True)
    pl.read_csv(markets_csv, infer_schema=False).write_parquet(markets_out)

    return {
        "batch_id": batch_id,
        "rows_source": rows_source,
        "rows_batch": df.height,
        "since": since.isoformat() if since else None,
        "max_date": max_date.isoformat() if max_date else None,
        "raw_path": str(out),
        "markets_path": str(markets_out),
        "source_hash": source_hash,
    }


def run_ingestion(
    *,
    base_url: str = config.HDX_BASE_URL,
    source_file: str | None = None,
    markets_file: str | None = None,
    max_date: date | None = None,
    state_file: Path = config.STATE_FILE,
    landing_dir: Path = config.LANDING_DIR,
    raw_dir: Path = config.RAW_DIR,
    lookback_days: int = config.LOOKBACK_DAYS,
    session: requests.Session | None = None,
) -> dict:
    """Jalankan ingestion dari HDX, atau dari berkas lokal bila `source_file` diisi."""
    if source_file:
        if not markets_file:
            raise ValueError("Mode berkas lokal butuh source_file dan markets_file")
        prices_path, markets_path = Path(source_file), Path(markets_file)
        source_hash, downloaded = md5_of(prices_path), False
        log.info("Mode berkas lokal: %s", prices_path)
    else:
        session = session or requests.Session()
        session.headers["User-Agent"] = USER_AGENT
        package = fetch_package(session, base_url, config.HDX_DATASET_ID)
        prices_res = pick_resource(package, config.PRICES_RESOURCE)
        markets_res = pick_resource(package, config.MARKETS_RESOURCE)
        prices_path = landing_dir / f"wfp_food_prices_idn_{prices_res.md5[:12]}.csv"
        markets_path = landing_dir / f"wfp_markets_idn_{markets_res.md5[:12]}.csv"
        downloaded = download_resource(session, prices_res, prices_path)
        download_resource(session, markets_res, markets_path)
        source_hash = prices_res.md5
        log.info(
            "Sumber: %s, last_modified %s, MD5 %s",
            config.HDX_DATASET_ID,
            prices_res.last_modified,
            source_hash,
        )

    state = load_state(state_file)
    watermark = state.get("watermark_date")
    since = date.fromisoformat(watermark) - timedelta(days=lookback_days) if watermark else None
    manifest = write_raw_batch(prices_path, markets_path, raw_dir, source_hash, since, max_date)
    manifest.update(
        {
            "watermark_before": watermark,
            "downloaded": downloaded,
            "landing_path": str(prices_path),
        }
    )
    log.info(
        "Batch %s: %d dari %d baris sumber (watermark sebelumnya %s)",
        manifest["batch_id"],
        manifest["rows_batch"],
        manifest["rows_source"],
        watermark,
    )
    return manifest
