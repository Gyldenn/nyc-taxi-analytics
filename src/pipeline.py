"""Main entry point — runs the full NYC Taxi Analytics pipeline.

Usage:
    python src/pipeline.py

Steps:
    1. Ingest   — download raw parquet + zone lookup if not cached
    2. Clean    — PySpark quality filters + feature engineering
    3. Analyse  — Spark SQL queries -> CSV outputs
"""
import sys
from pathlib import Path

# Allow running directly as `python src/pipeline.py`
sys.path.insert(0, str(Path(__file__).parent))

from ingest import ingest
from clean import clean_trips
from transform import run_analyses


def _build_spark():
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.master("local[*]")
        .appName("nyc-taxi-analytics")
        .config("spark.driver.memory", "4g")
        # Avoid 200 shuffle partitions for a laptop workload
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.enabled", "true")
        # NYC timestamps
        .config("spark.sql.session.timeZone", "America/New_York")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )


def main() -> None:
    print("=" * 55)
    print("  NYC Yellow Taxi Demand Analytics — Jan 2024")
    print("=" * 55)

    # 1. Ingest
    print("\n[1/3] Ingestion")
    ingest()

    # 2. Clean
    print("\n[2/3] Cleaning & feature engineering (PySpark)")
    spark = _build_spark()
    spark.sparkContext.setLogLevel("ERROR")
    clean_trips(spark)

    # 3. Analyse
    print("\n[3/3] SQL analyses")
    run_analyses(spark)

    spark.stop()

    print("\n" + "=" * 55)
    print("  Pipeline complete. Results in outputs/")
    print("=" * 55)


if __name__ == "__main__":
    main()
