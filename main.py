"""
main.py — Healthcare Medallion Pipeline Entry Point
=====================================================
Runs the full pipeline: Bronze → Silver → Gold.
Use this for manual execution or CI/CD triggers.

Usage:
    python main.py                          # full run
    python main.py --since 2024-01-02      # incremental from date
    python main.py --dag                   # run via Prefect DAG
"""

import argparse
import sys
import os
import time

# Allow imports from project root
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pipeline.utils import get_spark, get_logger
from pipeline.bronze.bronze_layer import run as bronze_run
from pipeline.silver.silver_layer import run as silver_run
from pipeline.gold.gold_layer     import run as gold_run
import config.config as cfg

logger = get_logger("main")


def run_full_pipeline(since_date: str = None, csv_path: str = None):
    """
    Execute Bronze → Silver → Gold sequentially.

    Args:
        since_date: Override incremental filter date (YYYY-MM-DD).
        csv_path:   Override source CSV path.
    """
    start = time.perf_counter()

    if since_date:
        cfg.LAST_RUN_DATE = since_date
        logger.info(f"Incremental mode — loading records since: {since_date}")

    os.makedirs(cfg.OUTPUT_DIR, exist_ok=True)

    logger.info("▶  PIPELINE START")
    logger.info(f"   Source CSV : {csv_path or cfg.RAW_CSV}")
    logger.info(f"   Since date : {cfg.LAST_RUN_DATE}")

    spark = get_spark()

    try:
        # ── Bronze ───────────────────────────────────────────────────────────
        df_bronze = bronze_run(spark=spark, csv_path=csv_path or cfg.RAW_CSV)

        # ── Silver ───────────────────────────────────────────────────────────
        df_silver = silver_run(spark=spark, df_bronze=df_bronze)

        # ── Gold ─────────────────────────────────────────────────────────────
        results = gold_run(spark=spark, df_silver=df_silver)

        elapsed = time.perf_counter() - start

        print("\n" + "=" * 55)
        print("  PIPELINE COMPLETE ✅")
        print("=" * 55)
        print(f"  Bronze records   : {df_bronze.count()}")
        print(f"  Silver records   : {df_silver.count()}")
        print(f"  Gold billing grps: {results['billing'].count()}")
        print(f"  Total time       : {elapsed:.2f}s")
        print(f"  Output dir       : {cfg.OUTPUT_DIR}")
        print(f"  Log file         : {cfg.LOG_FILE}")
        print("=" * 55)

    except FileNotFoundError as e:
        logger.error(f"[Runbook] Missing file → check data source. {e}")
        sys.exit(1)
    except Exception as e:
        logger.error(f"[Runbook] Pipeline failed → validate input. {e}")
        sys.exit(1)
    finally:
        spark.stop()


def run_dag(csv_path: str = None):
    """Run pipeline via Prefect DAG."""
    from dags.pipeline_dag import pipeline_flow
    pipeline_flow(csv_path=csv_path)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Healthcare Medallion Pipeline")
    parser.add_argument("--since", type=str, default=None,
                        help="Incremental date filter: load records after this date (YYYY-MM-DD)")
    parser.add_argument("--csv",   type=str, default=None,
                        help="Path to source CSV (default: data/patients.csv)")
    parser.add_argument("--dag",   action="store_true",
                        help="Run via Prefect DAG instead of direct execution")
    args = parser.parse_args()

    if args.dag:
        run_dag(csv_path=args.csv)
    else:
        run_full_pipeline(since_date=args.since, csv_path=args.csv)
