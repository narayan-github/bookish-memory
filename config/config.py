"""
config/config.py — Central Pipeline Configuration
"""

import os

# ── Paths ────────────────────────────────────────────────────────────────────
BASE_DIR        = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR        = os.path.join(BASE_DIR, "data")
OUTPUT_DIR      = os.path.join(BASE_DIR, "output")

RAW_CSV         = os.path.join(DATA_DIR, "patients.csv")
BRONZE_PATH     = os.path.join(OUTPUT_DIR, "bronze")
SILVER_PATH     = os.path.join(OUTPUT_DIR, "silver")
GOLD_PATH       = os.path.join(OUTPUT_DIR, "gold")

# ── Incremental Ingestion ─────────────────────────────────────────────────────
LAST_RUN_DATE   = "2024-01-01"          # records with visit_date > this are loaded

# ── Schema ───────────────────────────────────────────────────────────────────
EXPECTED_COLUMNS = [
    "patient_id",
    "name",
    "age",
    "diagnosis",
    "visit_date",
    "billing_amount",
]

# ── Spark ─────────────────────────────────────────────────────────────────────
APP_NAME        = "HealthcareMedallionPipeline"

# ── Logging ───────────────────────────────────────────────────────────────────
LOG_FILE        = os.path.join(OUTPUT_DIR, "pipeline.log")
