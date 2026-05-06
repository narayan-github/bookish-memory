"""
dags/pipeline_dag.py
=====================
Prefect DAG — Healthcare Medallion Pipeline
Orchestrates: Bronze → Silver → Gold with retry logic.
"""

from prefect import flow, task
from prefect.tasks import task_input_hash
from datetime import timedelta
import logging
from typing import Optional


logger = logging.getLogger("prefect.pipeline")


# ── Tasks ────────────────────────────────────────────────────────────────────

@task(
    name="bronze_ingestion",
    retries=3,
    retry_delay_seconds=10,
    cache_key_fn=task_input_hash,
    cache_expiration=timedelta(hours=1),
)
def bronze_task(csv_path: Optional[str] = None):
    """
    Prefect Task: Run the Bronze ingestion layer.
    Retries up to 3 times on failure (Exercise 2 — retry logic).
    """
    from pipeline.bronze.bronze_layer import run
    from pipeline.utils import get_spark

    logger.info("[DAG] Starting Bronze task …")
    spark = get_spark()
    kwargs = {"spark": spark}
    if csv_path:
        kwargs["csv_path"] = csv_path
    df = run(**kwargs)
    count = df.count()
    logger.info(f"[DAG] Bronze task complete — {count} records ingested")
    return count


@task(
    name="silver_cleaning",
    retries=2,
    retry_delay_seconds=5,
)
def silver_task():
    """
    Prefect Task: Run the Silver cleaning layer.
    Reads from the Bronze Parquet written by bronze_task.
    """
    from pipeline.silver.silver_layer import run
    from pipeline.utils import get_spark

    logger.info("[DAG] Starting Silver task …")
    spark = get_spark()
    df = run(spark=spark)
    count = df.count()
    logger.info(f"[DAG] Silver task complete — {count} clean records")
    return count


@task(
    name="gold_aggregation",
    retries=2,
    retry_delay_seconds=5,
)
def gold_task():
    """
    Prefect Task: Run the Gold aggregation layer.
    Reads from Silver Parquet written by silver_task.
    """
    from pipeline.gold.gold_layer import run
    from pipeline.utils import get_spark

    logger.info("[DAG] Starting Gold task …")
    spark = get_spark()
    results = run(spark=spark)
    billing_count = results["billing"].count()
    logger.info(f"[DAG] Gold task complete — {billing_count} billing groups")
    return billing_count


# ── Flow ─────────────────────────────────────────────────────────────────────

@flow(
    name="healthcare-medallion-pipeline",
    description="Bronze → Silver → Gold healthcare data pipeline orchestrated by Prefect.",
)
def pipeline_flow(csv_path: Optional[str] = None):
    """
    Main Prefect flow. Tasks run sequentially:
      bronze_task → silver_task → gold_task

    Args:
        csv_path: Optional override for the source CSV path.
    """
    print("\n" + "=" * 55)
    print("  Prefect DAG: Healthcare Medallion Pipeline")
    print("=" * 55)

    b_count = bronze_task(csv_path=csv_path)
    s_count = silver_task()
    g_count = gold_task()

    print("\n── DAG Summary ──────────────────────────────────────")
    print(f"  Bronze records ingested : {b_count}")
    print(f"  Silver records cleaned  : {s_count}")
    print(f"  Gold billing groups     : {g_count}")
    print("  Status                  : ✅ SUCCESS")
    print("─" * 52)


# ── Entry point ───────────────────────────────────────────────────────────────

if __name__ == "__main__":
    pipeline_flow()
