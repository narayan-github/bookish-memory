"""
pipeline/bronze/bronze_layer.py
================================
Bronze Layer — Raw Ingestion
Responsibility: Read CSV as-is and persist to Parquet (append mode).
No transformation — truth is preserved exactly as received.
"""

import os
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, lit, current_timestamp

from pipeline.utils import get_spark, get_logger
from config.config import RAW_CSV, BRONZE_PATH, LAST_RUN_DATE, EXPECTED_COLUMNS


logger = get_logger("bronze")


def ingest(spark: SparkSession, csv_path: str = RAW_CSV) -> DataFrame:
    """
    Read raw patient CSV into a Spark DataFrame.

    Args:
        spark: Active SparkSession.
        csv_path: Path to the source CSV file.

    Returns:
        Raw DataFrame with all original columns plus ingestion metadata.

    Raises:
        FileNotFoundError: If the CSV does not exist.
        Exception: For any Spark read error.
    """
    if not os.path.exists(csv_path):
        raise FileNotFoundError(f"[Bronze] Source file not found: {csv_path}")

    logger.info(f"Ingesting raw CSV from: {csv_path}")
    try:
        df = (
            spark.read
            .option("header", "true")
            .option("inferSchema", "true")
            .csv(csv_path)
        )
        # ── Schema Evolution: detect new/missing columns ─────────────────────
        actual_cols   = set(df.columns)
        expected_cols = set(EXPECTED_COLUMNS)
        new_cols      = actual_cols - expected_cols
        missing_cols  = expected_cols - actual_cols

        if new_cols:
            logger.warning(f"[Schema Evolution] New columns detected: {new_cols}")
        if missing_cols:
            logger.warning(f"[Schema Evolution] Expected columns missing: {missing_cols}")

        # Add ingestion metadata columns
        df = df.withColumn("_ingested_at", current_timestamp())

        count = df.count()
        logger.info(f"Raw records loaded: {count} | Columns: {df.columns}")
        return df

    except Exception as e:
        logger.error(f"[Bronze] Failed to ingest data: {e}")
        raise


def incremental_filter(df: DataFrame, since_date: str = LAST_RUN_DATE) -> DataFrame:
    """
    Filter to only records newer than `since_date`
    (Incremental Ingestion — Lab Step 4).

    Args:
        df: Raw DataFrame with a visit_date column.
        since_date: ISO date string 'YYYY-MM-DD'.

    Returns:
        Filtered DataFrame.
    """
    logger.info(f"Applying incremental filter: visit_date > {since_date}")
    filtered = df.filter(col("visit_date") > lit(since_date))
    logger.info(f"Records after incremental filter: {filtered.count()}")
    return filtered


def write_bronze(df: DataFrame, path: str = BRONZE_PATH) -> None:
    """
    Persist the raw DataFrame to Parquet in append mode.
    Partitioned by visit_date for efficient downstream reads.

    Args:
        df: DataFrame to persist.
        path: Output path for the Bronze Parquet store.
    """
    logger.info(f"Writing Bronze layer → {path}")
    (
        df.write
        .mode("append")
        .partitionBy("visit_date")
        .parquet(path)
    )
    logger.info("Bronze write complete.")


def run(spark: SparkSession = None, csv_path: str = RAW_CSV) -> DataFrame:
    """
    Orchestrate the full Bronze stage:
      ingest → incremental filter → write Parquet → return DataFrame.
    """
    spark = spark or get_spark()
    logger.info("=" * 50)
    logger.info("  BRONZE LAYER START")
    logger.info("=" * 50)

    df_raw        = ingest(spark, csv_path)
    df_incremental = incremental_filter(df_raw)
    write_bronze(df_incremental)

    logger.info("BRONZE LAYER COMPLETE")
    return df_incremental
