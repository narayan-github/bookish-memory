"""
tests/test_pipeline.py
=======================
Unit Tests — Healthcare Medallion Pipeline
Tests Bronze, Silver, and Gold layers using an in-memory Spark session.
Run with: pytest tests/ -v
"""

import os
import pytest
import shutil
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType


# ── Fixtures ─────────────────────────────────────────────────────────────────

@pytest.fixture(scope="session")
def spark():
    """Shared SparkSession for the entire test session."""
    session = (
        SparkSession.builder
        .appName("TestPipeline")
        .master("local[1]")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture()
def sample_df(spark):
    """Small in-memory patient DataFrame for unit tests."""
    data = [
        (1, "Alice",   30,   "Diabetes", "2024-01-02", 200.0),
        (2, "Bob",     45,   "Cardiac",  "2024-01-02", 500.0),
        (3, "Charlie", None, "Diabetes", "2024-01-03", 300.0),
        (3, "Charlie", None, "Diabetes", "2024-01-03", 300.0),   # duplicate
        (4, "David",   50,   "Cardiac",  "2024-01-04", None),
    ]
    schema = StructType([
        StructField("patient_id",     IntegerType(), True),
        StructField("name",           StringType(),  True),
        StructField("age",            IntegerType(), True),
        StructField("diagnosis",      StringType(),  True),
        StructField("visit_date",     StringType(),  True),
        StructField("billing_amount", DoubleType(),  True),
    ])
    return spark.createDataFrame(data, schema)


# ── Bronze Tests ──────────────────────────────────────────────────────────────

class TestBronzeLayer:

    def test_ingest_reads_csv(self, spark, tmp_path):
        """Bronze layer should read a CSV and return a non-empty DataFrame."""
        csv_path = str(tmp_path / "patients.csv")
        with open(csv_path, "w") as f:
            f.write("patient_id,name,age,diagnosis,visit_date,billing_amount\n")
            f.write("1,Alice,30,Diabetes,2024-01-02,200\n")
            f.write("2,Bob,45,Cardiac,2024-01-03,500\n")

        from pipeline.bronze.bronze_layer import ingest
        df = ingest(spark, csv_path=csv_path)
        assert df.count() == 2

    def test_incremental_filter(self, spark, sample_df):
        """Incremental filter should exclude records on or before the cutoff date."""
        from pipeline.bronze.bronze_layer import incremental_filter
        df_filtered = incremental_filter(sample_df, since_date="2024-01-02")
        # Only rows with visit_date > 2024-01-02 should remain
        dates = [r["visit_date"] for r in df_filtered.collect()]
        assert all(d > "2024-01-02" for d in dates)

    def test_ingest_missing_file_raises(self, spark):
        """Bronze ingest should raise FileNotFoundError for missing CSV."""
        from pipeline.bronze.bronze_layer import ingest
        with pytest.raises(FileNotFoundError):
            ingest(spark, csv_path="/nonexistent/path/patients.csv")


# ── Silver Tests ──────────────────────────────────────────────────────────────

class TestSilverLayer:

    def test_remove_duplicates(self, spark, sample_df):
        """Silver layer should remove duplicate patient_id rows."""
        from pipeline.silver.silver_layer import remove_duplicates
        df_clean = remove_duplicates(sample_df)
        patient_ids = [r["patient_id"] for r in df_clean.collect()]
        assert len(patient_ids) == len(set(patient_ids)), "Duplicate patient_ids found after dedup"

    def test_handle_nulls_billing(self, spark, sample_df):
        """Null billing_amount values should be filled with 0."""
        from pipeline.silver.silver_layer import remove_duplicates, handle_nulls
        df = remove_duplicates(sample_df)
        df_clean = handle_nulls(df)
        nulls = df_clean.filter(df_clean["billing_amount"].isNull()).count()
        assert nulls == 0, "billing_amount still has null values"

    def test_handle_nulls_age(self, spark, sample_df):
        """Null age values should be imputed with the mean."""
        from pipeline.silver.silver_layer import remove_duplicates, handle_nulls
        df = remove_duplicates(sample_df)
        df_clean = handle_nulls(df)
        nulls = df_clean.filter(df_clean["age"].isNull()).count()
        assert nulls == 0, "age column still has null values"

    def test_row_count_after_clean(self, spark, sample_df):
        """After dedup + null handling, row count should be 4 (1 duplicate removed)."""
        from pipeline.silver.silver_layer import remove_duplicates, handle_nulls
        df = remove_duplicates(sample_df)
        df = handle_nulls(df)
        assert df.count() == 4


# ── Gold Tests ────────────────────────────────────────────────────────────────

class TestGoldLayer:

    def test_billing_by_diagnosis(self, spark, sample_df):
        """Gold billing aggregation should return one row per diagnosis."""
        from pipeline.silver.silver_layer import remove_duplicates, handle_nulls
        from pipeline.gold.gold_layer import billing_by_diagnosis

        df = handle_nulls(remove_duplicates(sample_df))
        billing = billing_by_diagnosis(df)

        # Two diagnoses: Diabetes, Cardiac
        assert billing.count() == 2

    def test_billing_totals_are_positive(self, spark, sample_df):
        """All total_billing values in Gold should be >= 0."""
        from pipeline.silver.silver_layer import remove_duplicates, handle_nulls
        from pipeline.gold.gold_layer import billing_by_diagnosis

        df = handle_nulls(remove_duplicates(sample_df))
        billing = billing_by_diagnosis(df)
        negatives = billing.filter(billing["total_billing"] < 0).count()
        assert negatives == 0

    def test_daily_count_columns(self, spark, sample_df):
        """daily_patient_count output must have visit_date and daily_visits columns."""
        from pipeline.silver.silver_layer import remove_duplicates, handle_nulls
        from pipeline.gold.gold_layer import daily_patient_count

        df = handle_nulls(remove_duplicates(sample_df))
        daily = daily_patient_count(df)
        assert "visit_date"   in daily.columns
        assert "daily_visits" in daily.columns

    def test_diagnosis_age_profile(self, spark, sample_df):
        """Age profile aggregation should return avg_age per diagnosis."""
        from pipeline.silver.silver_layer import remove_duplicates, handle_nulls
        from pipeline.gold.gold_layer import diagnosis_age_profile

        df = handle_nulls(remove_duplicates(sample_df))
        profile = diagnosis_age_profile(df)
        assert "avg_age" in profile.columns
        assert profile.count() > 0


# ── Integration Test ──────────────────────────────────────────────────────────

class TestEndToEnd:

    def test_full_pipeline_runs(self, spark, tmp_path):
        """Full Bronze → Silver → Gold pipeline should complete without errors."""
        import sys, os
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

        # Write a temp CSV
        csv_path = str(tmp_path / "patients.csv")
        with open(csv_path, "w") as f:
            f.write("patient_id,name,age,diagnosis,visit_date,billing_amount\n")
            f.write("1,Alice,30,Diabetes,2024-01-02,200\n")
            f.write("2,Bob,45,Cardiac,2024-01-03,500\n")
            f.write("3,Charlie,,Diabetes,2024-01-04,300\n")
            f.write("4,David,50,Cardiac,2024-01-05,\n")

        # Override output paths to tmp for isolation
        import config.config as cfg
        original_bronze = cfg.BRONZE_PATH
        original_silver = cfg.SILVER_PATH
        original_gold   = cfg.GOLD_PATH

        cfg.BRONZE_PATH = str(tmp_path / "bronze")
        cfg.SILVER_PATH = str(tmp_path / "silver")
        cfg.GOLD_PATH   = str(tmp_path / "gold")

        try:
            from pipeline.bronze.bronze_layer import run as bronze_run
            from pipeline.silver.silver_layer import run as silver_run
            from pipeline.gold.gold_layer     import run as gold_run

            df_bronze = bronze_run(spark=spark, csv_path=csv_path)
            df_silver = silver_run(spark=spark, df_bronze=df_bronze)
            results   = gold_run(spark=spark,   df_silver=df_silver)

            assert df_bronze.count() > 0
            assert df_silver.count() > 0
            assert results["billing"].count() > 0
        finally:
            cfg.BRONZE_PATH = original_bronze
            cfg.SILVER_PATH = original_silver
            cfg.GOLD_PATH   = original_gold
