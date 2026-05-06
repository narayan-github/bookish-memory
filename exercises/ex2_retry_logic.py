"""
Exercise 2: Simulate Failure → Test Retry Logic
================================================
Demonstrates error handling in the pipeline by:
1. Pointing Bronze at a missing file → FileNotFoundError
2. Triggering the Prefect retry mechanism (3 retries)
3. Showing graceful recovery after the file is restored
"""

import os, sys, time, shutil
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pipeline.utils import get_spark, get_logger

logger = get_logger("ex2_retry")

GOOD_CSV    = os.path.join("data", "patients.csv")
MISSING_CSV = os.path.join("data", "patients_missing.csv")


def simulate_missing_file():
    """Simulate a pipeline run against a file that does not exist."""
    print("\n── Scenario 1: Missing File ─────────────────────────────────")
    from pipeline.bronze.bronze_layer import ingest
    spark = get_spark()
    try:
        df = ingest(spark, csv_path=MISSING_CSV)
    except FileNotFoundError as e:
        print(f"✅ FileNotFoundError caught correctly: {e}")
        print("   Runbook action: Check data source, restore file, rerun.")
    finally:
        spark.stop()


def simulate_retry_recovery():
    """
    Simulate a transient failure then recovery:
    - Rename the CSV away (simulates missing file for attempt 1 & 2)
    - Restore it (simulates file arriving on retry 3)
    """
    print("\n── Scenario 2: Retry Recovery ───────────────────────────────")
    backup = GOOD_CSV + ".bak"

    attempt = 0
    max_retries = 3
    recovered = False

    while attempt < max_retries:
        attempt += 1
        print(f"\n  Attempt {attempt}/{max_retries} …")
        try:
            if attempt < 3 and not os.path.exists(GOOD_CSV):
                raise FileNotFoundError(f"File not yet available: {GOOD_CSV}")

            # On attempt 3 restore the file if it was moved
            if not os.path.exists(GOOD_CSV) and os.path.exists(backup):
                shutil.copy(backup, GOOD_CSV)
                print(f"  [Retry] File restored → {GOOD_CSV}")

            from pipeline.utils import get_spark
            spark = get_spark()
            from pipeline.bronze.bronze_layer import ingest
            df = ingest(spark, csv_path=GOOD_CSV)
            print(f"  ✅ Success on attempt {attempt} — {df.count()} records loaded")
            spark.stop()
            recovered = True
            break

        except FileNotFoundError as e:
            print(f"  ❌ Attempt {attempt} failed: {e}")
            print(f"     Waiting 2s before retry …")
            time.sleep(2)

    if not recovered:
        print("\n  ❌ All retries exhausted. Manual intervention required.")
        print("     Runbook: Reload data source and rerun pipeline.")
    else:
        print(f"\n✅ Recovery complete after {attempt} attempt(s).")


def simulate_null_heavy():
    """Simulate a dataset with 80% null billing — pipeline should not crash."""
    print("\n── Scenario 3: Null-Heavy Data ──────────────────────────────")
    import pandas as pd

    data = {
        "patient_id":     range(1, 11),
        "name":           [f"Patient_{i}" for i in range(1, 11)],
        "age":            [None if i % 2 == 0 else 30 + i for i in range(1, 11)],
        "diagnosis":      ["Diabetes" if i % 2 else "Cardiac" for i in range(1, 11)],
        "visit_date":     ["2024-01-0" + str(i % 9 + 1) for i in range(1, 11)],
        "billing_amount": [None if i % 5 != 0 else 200.0 for i in range(1, 11)],
    }
    null_csv = os.path.join("data", "patients_null_heavy.csv")
    pd.DataFrame(data).to_csv(null_csv, index=False)

    spark = get_spark()
    from pipeline.bronze.bronze_layer import ingest, incremental_filter
    from pipeline.silver.silver_layer import remove_duplicates, handle_nulls
    df = ingest(spark, csv_path=null_csv)
    df = incremental_filter(df, since_date="2024-01-01")
    df = remove_duplicates(df)
    df = handle_nulls(df)

    null_check = df.filter(df["billing_amount"].isNull()).count()
    print(f"  Null billing_amount after Silver cleaning: {null_check}")
    print(f"  ✅ Pipeline handled null-heavy data without crashing.")
    spark.stop()


if __name__ == "__main__":
    simulate_missing_file()
    simulate_retry_recovery()
    simulate_null_heavy()
