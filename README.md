# Healthcare Medallion Pipeline (PySpark)

## Overview
A production-grade PySpark ETL pipeline implementing the **Medallion Architecture** (Bronze → Silver → Gold) for a hospital data system.

Built with **PySpark**, orchestrated via **Prefect**, tested with **pytest**, and ready for CI/CD via **GitHub Actions**.

---

## Architecture

```
data/patients.csv
       │
       ▼
  ┌─────────┐
  │ BRONZE  │  Raw ingestion — CSV → Parquet (append, partitioned by visit_date)
  │         │  + Incremental filter (visit_date > LAST_RUN_DATE)
  │         │  + Schema evolution detection
  └────┬────┘
       │
       ▼
  ┌─────────┐
  │ SILVER  │  Cleaning — dedup, null imputation, type casting
  │         │  mergeSchema for schema evolution support
  └────┬────┘
       │
       ▼
  ┌─────────┐
  │  GOLD   │  Aggregations — billing by diagnosis, daily counts, age profile
  │         │  Idempotent overwrite (no double counting on reruns)
  └────┬────┘
       │
       ▼
  output/gold/
```

---

## Project Structure

```
healthcare-medallion-pipeline/
├── data/
│   └── patients.csv
├── pipeline/
│   ├── utils.py                  # SparkSession factory + logger
│   ├── bronze/bronze_layer.py    # Raw ingestion
│   ├── silver/silver_layer.py    # Cleaning
│   └── gold/gold_layer.py        # Aggregation
├── dags/
│   └── pipeline_dag.py           # Prefect DAG
├── tests/
│   └── test_pipeline.py          # pytest unit + integration tests
├── exercises/
│   ├── ex1_schema_evolution.py   # Exercise 1
│   ├── ex2_retry_logic.py        # Exercise 2
│   └── ex3_optimization.py       # Exercise 3
├── config/
│   └── config.py                 # Central config (paths, dates, schema)
├── .github/workflows/
│   └── pipeline.yml              # GitHub Actions CI/CD
├── main.py                       # Single entry point
├── requirements.txt
└── README.md
```

---

## Setup

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

---

## Usage

```bash
# Full pipeline run
python main.py

# Incremental mode (only load records after 2024-01-02)
python main.py --since 2024-01-02

# Custom CSV
python main.py --csv data/patients.csv

# Run via Prefect DAG
python main.py --dag

# Run unit tests
pytest tests/ -v

# Lab exercises
python exercises/ex1_schema_evolution.py
python exercises/ex2_retry_logic.py
python exercises/ex3_optimization.py
```

---

## Output

| Path | Contents |
|------|---------|
| `output/bronze/` | Raw Parquet, partitioned by visit_date |
| `output/silver/` | Cleaned Parquet, partitioned by visit_date |
| `output/gold/billing_by_diagnosis/` | Total & avg billing per diagnosis |
| `output/gold/daily_patient_count/`  | Patient visits per day |
| `output/gold/diagnosis_age_profile/`| Average age per diagnosis |
| `output/pipeline.log` | Full execution log |

---

## Runbook

| Failure | Action |
|---------|--------|
| `FileNotFoundError` | Check `data/patients.csv` exists |
| Null-heavy data | Silver layer auto-imputes; check log |
| Schema change | `mergeSchema=true` handles it; log warns of new columns |
| Pipeline crash | Check `output/pipeline.log`; rerun `python main.py` |
| Prefect retry | Bronze/Silver retry 3x/2x automatically |
