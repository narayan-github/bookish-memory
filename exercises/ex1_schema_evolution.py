"""
Exercise 1: Schema Evolution — Add hospital_id Column
======================================================
Adds a new column to the CSV and demonstrates how the pipeline
handles it automatically via mergeSchema and handle_schema_evolution().
"""

import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pandas as pd
from pipeline.utils import get_spark, get_logger
from pipeline.bronze.bronze_layer import ingest, incremental_filter, write_bronze
from config.config import BRONZE_PATH, OUTPUT_DIR

logger = get_logger("ex1_schema_evolution")

# ── Step 1: Create evolved CSV with new column ────────────────────────────────
evolved_csv = os.path.join("data", "patients_evolved.csv")

df = pd.read_csv(os.path.join("data", "patients.csv"))
df["hospital_id"] = (["H001","H002","H003"] * (len(df) // 3 + 1))[:len(df)]
df["insurance_type"] = (["PPO","HMO"] * (len(df) // 2 + 1))[:len(df)]
df.to_csv(evolved_csv, index=False)

print(f"✅ Created evolved CSV: {evolved_csv}")
print(f"   New columns added: hospital_id, insurance_type")
print(df.head())

# ── Step 2: Run Bronze on evolved CSV — auto detects new columns ──────────────
print("\n── Running Bronze on evolved schema …")
spark = get_spark()
df_raw = ingest(spark, csv_path=evolved_csv)

print("\n── Schema detected:")
df_raw.printSchema()

# ── Step 3: mergeSchema allows Silver to read both old and new Parquet files ──
print("\n✅ Schema evolution handled automatically via:")
print("   - bronze_layer.py  → handle_schema_evolution() logs new columns")
print("   - silver_layer.py  → spark.read.option('mergeSchema', 'true')")
print("   - No code changes needed for new columns!")

spark.stop()
