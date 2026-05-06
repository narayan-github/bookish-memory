"""
pipeline/gold/gold_layer.py
============================
Gold Layer — Aggregation & Business Metrics
Responsibility: Produce analytics-ready aggregates from Silver data.
Implements idempotent upsert logic so re-runs don't double-count.
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, sum as spark_sum, count as spark_count,
    avg as spark_avg, round as spark_round, current_timestamp
)

from pipeline.utils import get_spark, get_logger
from config.config import SILVER_PATH, GOLD_PATH


logger = get_logger("gold")


def read_silver(spark: SparkSession, path: str = SILVER_PATH) -> DataFrame:
    """
    Read the Silver Parquet store.

    Args:
        spark: Active SparkSession.
        path: Silver Parquet path.

    Returns:
        Cleaned Silver DataFrame.
    """
    logger.info(f"Reading Silver layer from: {path}")
    df = spark.read.option("mergeSchema", "true").parquet(path)
    logger.info(f"Silver records read: {df.count()}")
    return df


def billing_by_diagnosis(df: DataFrame) -> DataFrame:
    """
    Aggregate total and average billing amount per diagnosis.

    Args:
        df: Silver DataFrame.

    Returns:
        DataFrame with columns: diagnosis, total_billing, avg_billing, patient_count.
    """
    result = (
        df.groupBy("diagnosis")
        .agg(
            spark_round(spark_sum("billing_amount"), 2).alias("total_billing"),
            spark_round(spark_avg("billing_amount"), 2).alias("avg_billing"),
            spark_count("patient_id").alias("patient_count"),
        )
        .withColumn("_computed_at", current_timestamp())
    )
    logger.info(f"Billing by diagnosis — {result.count()} groups")
    return result


def daily_patient_count(df: DataFrame) -> DataFrame:
    """
    Count unique patient visits per day.

    Args:
        df: Silver DataFrame.

    Returns:
        DataFrame with columns: visit_date, daily_visits.
    """
    result = (
        df.groupBy("visit_date")
        .agg(spark_count("patient_id").alias("daily_visits"))
        .orderBy("visit_date")
        .withColumn("_computed_at", current_timestamp())
    )
    logger.info(f"Daily patient count — {result.count()} date groups")
    return result


def diagnosis_age_profile(df: DataFrame) -> DataFrame:
    """
    Average patient age per diagnosis — an extra analytical insight.

    Args:
        df: Silver DataFrame.

    Returns:
        DataFrame with columns: diagnosis, avg_age.
    """
    result = (
        df.groupBy("diagnosis")
        .agg(spark_round(spark_avg("age"), 1).alias("avg_age"))
    )
    logger.info(f"Diagnosis age profile — {result.count()} groups")
    return result


def write_gold(df: DataFrame, name: str) -> None:
    """
    Persist a Gold DataFrame to Parquet using overwrite (idempotent).
    Each re-run replaces the partition cleanly — no double counting.

    Args:
        df: Gold DataFrame to persist.
        name: Sub-folder name within the Gold path (e.g. 'billing', 'daily').
    """
    import os
    path = os.path.join(GOLD_PATH, name)
    logger.info(f"Writing Gold/{name} → {path}")
    df.write.mode("overwrite").parquet(path)
    logger.info(f"Gold/{name} write complete.")


def run(spark: SparkSession = None, df_silver: DataFrame = None) -> dict:
    """
    Orchestrate full Gold stage:
      read Silver → aggregate → write three Gold tables → return DataFrames.

    Args:
        spark: Optional SparkSession.
        df_silver: Optional pre-loaded Silver DataFrame.

    Returns:
        dict with keys 'billing', 'daily', 'age_profile'.
    """
    spark = spark or get_spark()
    logger.info("=" * 50)
    logger.info("  GOLD LAYER START")
    logger.info("=" * 50)

    df = df_silver if df_silver is not None else read_silver(spark)

    billing     = billing_by_diagnosis(df)
    daily       = daily_patient_count(df)
    age_profile = diagnosis_age_profile(df)

    write_gold(billing,     "billing_by_diagnosis")
    write_gold(daily,       "daily_patient_count")
    write_gold(age_profile, "diagnosis_age_profile")

    logger.info("GOLD LAYER COMPLETE")

    logger.info("\n── GOLD RESULTS ─────────────────────────")
    logger.info("Billing by Diagnosis:")
    billing.show(truncate=False)
    logger.info("Daily Patient Count:")
    daily.show(truncate=False)
    logger.info("Diagnosis Age Profile:")
    age_profile.show(truncate=False)

    return {"billing": billing, "daily": daily, "age_profile": age_profile}
