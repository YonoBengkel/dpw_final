"""Konfigurasi terpusat: path, sumber data, dan ambang kualitas.

Semua nilai bisa diganti lewat environment variable, sehingga kode yang sama berjalan di
venv lokal (Windows), di container Airflow, dan di GitHub Actions.
"""

from __future__ import annotations

import os
from pathlib import Path

PROJECT_DIR = Path(os.getenv("PROJECT_DIR", Path(__file__).resolve().parents[1]))

DATA_DIR = PROJECT_DIR / "data"
LANDING_DIR = DATA_DIR / "landing"
RAW_DIR = DATA_DIR / "raw"
VALIDATED_DIR = DATA_DIR / "validated"
QUARANTINE_DIR = DATA_DIR / "quarantine"
CLEAN_DIR = DATA_DIR / "clean"
SIMULATION_DIR = DATA_DIR / "simulation"

STATE_FILE = Path(os.getenv("STATE_FILE", PROJECT_DIR / "state" / "ingestion_state.json"))
WAREHOUSE_PATH = Path(os.getenv("DUCKDB_PATH", PROJECT_DIR / "warehouse" / "harga_pangan.duckdb"))
REPORTS_DIR = PROJECT_DIR / "reports"
METRICS_FILE = Path(
    os.getenv("METRICS_FILE", REPORTS_DIR / "monitoring" / "pipeline_metrics.jsonl")
)
DBT_DIR = PROJECT_DIR / "dbt"
DBT_BIN = os.getenv("DBT_BIN", "dbt")

# Sumber: WFP Food Prices for Indonesia di Humanitarian Data Exchange (CKAN API).
HDX_BASE_URL = os.getenv("HDX_BASE_URL", "https://data.humdata.org")
HDX_DATASET_ID = os.getenv("HDX_DATASET_ID", "wfp-food-prices-for-indonesia")
PRICES_RESOURCE = "Indonesia - Food Prices"
MARKETS_RESOURCE = "Indonesia - Markets"
# Host .invalid tidak pernah ada (RFC 2606): dipakai untuk simulasi gangguan jaringan.
UNREACHABLE_BASE_URL = "https://data.humdata.invalid"

# Skenario simulasi kegagalan untuk demo (parameter DAG `simulate_failure`).
SIMULATIONS = ("none", "network", "bad_rows", "bad_rows_failfast")

# Ingestion inkremental: baca ulang dua bulan terakhir agar revisi data ikut masuk.
LOOKBACK_DAYS = int(os.getenv("LOOKBACK_DAYS", "62"))

# Kontrak dan kualitas data.
NATIONAL_AVERAGE_MARKET_ID = 974
MAX_REJECT_RATIO = float(os.getenv("MAX_REJECT_RATIO", "0.01"))
OUTLIER_RATIO_LOW = 0.2
OUTLIER_RATIO_HIGH = 5.0
FRESHNESS_MAX_DAYS = int(os.getenv("FRESHNESS_MAX_DAYS", "80"))

# Sepuluh komoditas yang datanya bersambung sampai 2026 (dipakai analisis).
MAIN_COMMODITIES = (
    "Chili (red, curly)",
    "Chili (red, large)",
    "Eggs",
    "Garlic (medium)",
    "Meat (beef, first quality)",
    "Meat (chicken)",
    "Oil (vegetable)",
    "Onions (shallot, medium)",
    "Rice (medium quality)",
    "Sugar (local)",
)
import sys
