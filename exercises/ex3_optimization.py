"""
Exercise 3: Pipeline Performance Optimisation
=============================================
Demonstrates three PySpark optimisation techniques from the lab:
1. Partitioning by visit_date (already in pipeline)
2. Broadcast join for small lookup tables
3. Partition tuning (shuffle partitions)
"""

import os, sys, time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pipeline.utils import get_spark, get_logger
from pyspark.sql.functions import broadcast, col

logger = get_logger("ex3_optimization")


def run():
    spark = get_spark()

    # ── Load cleaned Silver data ──────────────────────────────────────────────
    from pipeline.bronze.bronze_layer import ingest, incremental_filter
    from pipeline.silver.silver_layer import remove_duplicates, handle_nulls, cast_types
    from config.config import RAW_CSV

    df = ingest(spark, csv_path=RAW_CSV)
    df = incremental_filter(df)
    df = remove_duplicates(df)
    df = handle_nulls(df)
    df = cast_types(df)
    df.cache()          # cache so re-use in experiments is instant

    print("\n" + "=" * 55)
    print("  Exercise 3: Performance Optimisation")
    print("=" * 55)

    # ── Experiment 1: Partition tuning ───────────────────────────────────────
    print("\n[ 1 ] Partition Tuning")
    print(f"  Default shuffle partitions : {spark.conf.get('spark.sql.shuffle.partitions')}")

    spark.conf.set("spark.sql.shuffle.partitions", "4")   # tuned for small data
    t0 = time.perf_counter()
    billing_tuned = df.groupBy("diagnosis").sum("billing_amount")
    billing_tuned.collect()
    t_tuned = time.perf_counter() - t0
    print(f"  Tuned (4 partitions) time  : {t_tuned:.4f}s")

    # ── Experiment 2: Broadcast Join ─────────────────────────────────────────
    print("\n[ 2 ] Broadcast Join (large table × small lookup)")

    # Small lookup: diagnosis → category
    lookup_data = [
        ("Diabetes", "Chronic"),
        ("Cardiac",  "Acute"),
        ("Flu",      "Acute"),
    ]
    df_lookup = spark.createDataFrame(lookup_data, ["diagnosis", "category"])

    # Without broadcast
    t0 = time.perf_counter()
    df.join(df_lookup, "diagnosis").collect()
    t_normal = time.perf_counter() - t0

    # With broadcast (forces the small table to be replicated on each executor)
    t0 = time.perf_counter()
    df.join(broadcast(df_lookup), "diagnosis").collect()
    t_broadcast = time.perf_counter() - t0

    print(f"  Normal join time    : {t_normal:.4f}s")
    print(f"  Broadcast join time : {t_broadcast:.4f}s")
    print(f"  Speedup             : {t_normal/max(t_broadcast,0.0001):.2f}x")
    print("  (Broadcast wins significantly at scale — shuffles avoided)")

    # ── Experiment 3: Write with partitionBy ─────────────────────────────────
    print("\n[ 3 ] Partitioned Write (visit_date)")
    print("  Writing Silver output partitioned by visit_date …")
    output_path = os.path.join("output", "silver_optimized")
    t0 = time.perf_counter()
    (
        df.write
        .mode("overwrite")
        .partitionBy("visit_date")
        .parquet(output_path)
    )
    t_write = time.perf_counter() - t0
    print(f"  Partitioned write done in  : {t_write:.4f}s")
    print(f"  Output: {output_path}")

    # ── Summary ───────────────────────────────────────────────────────────────
    print("\n── Optimisation Summary ─────────────────────────────────────")
    print("  Technique              Applied In")
    print("  ─────────────────────  ─────────────────────────────────────")
    print("  Partition tuning       spark.sql.shuffle.partitions=4")
    print("  Broadcast join         pyspark.sql.functions.broadcast()")
    print("  partitionBy(date)      silver_layer.py write_silver()")
    print("  Schema merge           mergeSchema=true on Parquet reads")
    print("  Layer caching          df.cache() between stages")

    df.unpersist()
    spark.stop()


if __name__ == "__main__":
    run()
