"""
pipeline/silver/silver_layer.py
================================
Silver Layer — Cleaning & Standardisation
Responsibility: Remove duplicates, impute nulls, cast types,
and persist clean data partitioned by visit_date.
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, round as spark_round, to_date, current_timestamp

from pipeline.utils import get_spark, get_logger
from config.config import BRONZE_PATH, SILVER_PATH


logger = get_logger("silver")


def read_bronze(spark: SparkSession, path: str = BRONZE_PATH) -> DataFrame:
    """
    Read Bronze Parquet with mergeSchema enabled to handle schema evolution.

    Args:
        spark: Active SparkSession.
        path: Bronze Parquet store path.

    Returns:
        Raw Bronze DataFrame.
    """
    logger.info(f"Reading Bronze layer from: {path}")
    df = (
        spark.read
        .option("mergeSchema", "true")   # Step 6: Schema Evolution
        .parquet(path)
    )
    logger.info(f"Bronze records read: {df.count()}")
    return df


def remove_duplicates(df: DataFrame) -> DataFrame:
    """
    Drop exact duplicate patient_id rows, keeping first occurrence.

    Args:
        df: Input DataFrame.

    Returns:
        De-duplicated DataFrame.
    """
    before = df.count()
    df = df.dropDuplicates(["patient_id"])
    after  = df.count()
    logger.info(f"Duplicates removed: {before - after} | Remaining: {after}")
    return df


def handle_nulls(df: DataFrame) -> DataFrame:
    """
    Impute null values:
      - billing_amount → 0
      - age → mean age (computed dynamically)
      - name → 'Unknown'

    Args:
        df: Input DataFrame.

    Returns:
        DataFrame with nulls handled.
    """
    # Compute mean age dynamically
    mean_age = df.selectExpr("mean(age) as mean_age").collect()[0]["mean_age"]
    mean_age = round(mean_age, 1) if mean_age else 0.0

    null_age     = df.filter(col("age").isNull()).count()
    null_billing = df.filter(col("billing_amount").isNull()).count()
    null_name    = df.filter(col("name").isNull()).count()

    df = df.fillna({
        "billing_amount": 0.0,
        "age":            mean_age,
        "name":           "Unknown",
    })

    logger.info(f"Nulls imputed — age: {null_age} (mean={mean_age}), billing: {null_billing}, name: {null_name}")
    return df


def cast_types(df: DataFrame) -> DataFrame:
    """
    Ensure correct data types after CSV inference.

    Args:
        df: Input DataFrame.

    Returns:
        Type-corrected DataFrame.
    """
    df = (
        df
        .withColumn("visit_date",      to_date(col("visit_date"), "yyyy-MM-dd"))
        .withColumn("billing_amount",  col("billing_amount").cast("double"))
        .withColumn("age",             col("age").cast("integer"))
        .withColumn("_cleaned_at",     current_timestamp())
    )
    logger.info("Column types cast successfully.")
    return df


def write_silver(df: DataFrame, path: str = SILVER_PATH) -> None:
    """
    Persist cleaned DataFrame to Parquet (overwrite) partitioned by visit_date.

    Args:
        df: Cleaned DataFrame.
        path: Output path for the Silver Parquet store.
    """
    logger.info(f"Writing Silver layer → {path}")
    (
        df.write
        .mode("overwrite")
        .partitionBy("visit_date")
        .parquet(path)
    )
    logger.info("Silver write complete.")


def run(spark: SparkSession = None, df_bronze: DataFrame = None) -> DataFrame:
    """
    Orchestrate full Silver stage:
      read Bronze → de-duplicate → handle nulls → cast types → write → return.

    Args:
        spark: Optional SparkSession (created if None).
        df_bronze: Optional pre-loaded Bronze DataFrame (read from disk if None).
    """
    spark = spark or get_spark()
    logger.info("=" * 50)
    logger.info("  SILVER LAYER START")
    logger.info("=" * 50)

    df = df_bronze if df_bronze is not None else read_bronze(spark)
    df = remove_duplicates(df)
    df = handle_nulls(df)
    df = cast_types(df)
    write_silver(df)

    logger.info("SILVER LAYER COMPLETE")
    return df
