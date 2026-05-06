"""
pipeline/utils.py — Shared SparkSession factory and logger setup.
"""

import logging
import os
from pyspark.sql import SparkSession
from config.config import APP_NAME, LOG_FILE, OUTPUT_DIR


def get_spark() -> SparkSession:
    """
    Create or retrieve a singleton SparkSession configured for local mode.
    mergeSchema is enabled globally so schema evolution is handled automatically.
    """
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName(APP_NAME)
        .master("local[*]")
        # Schema evolution: merges Parquet schema across files automatically
        .config("spark.sql.parquet.mergeSchema", "true")
        # Suppress noisy Spark INFO logs in console
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def get_logger(name: str) -> logging.Logger:
    """
    Return a logger that writes to both console and OUTPUT_DIR/pipeline.log.
    """
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    logger = logging.getLogger(name)
    if not logger.handlers:
        logger.setLevel(logging.INFO)
        fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(name)s — %(message)s")

        fh = logging.FileHandler(LOG_FILE)
        fh.setFormatter(fmt)
        logger.addHandler(fh)

        ch = logging.StreamHandler()
        ch.setFormatter(fmt)
        logger.addHandler(ch)

    return logger
