"""PySpark cleaning and feature engineering for NYC Yellow Taxi data.

Cleaning steps applied:
  - Read raw parquet with schema inference (parquet is self-describing)
  - Cast key columns to stable types used downstream
  - Drop rows missing required fields (timestamps, location IDs)
  - Remove unknown taxi zones (LocationID 264, 265)
  - Remove implausible values: negative fares, zero distance, zero passengers
  - Remove extreme outliers: distance > 100 mi, fare > 500 USD
  - Remove implausible trip durations: < 1 min or > 720 min (12 h)
  - Restrict to calendar month Jan 2024 (guards against corrupt datetime rows)
  - Drop exact duplicates

Feature engineering added:
  - trip_duration_minutes  : float, elapsed time in minutes
  - hour_of_day            : int 0-23
  - day_of_week            : int 1-7 (1 = Sunday, Spark convention)
  - is_weekend             : int 0/1
  - fare_per_mile          : float, fare_amount / trip_distance
  - pickup_date            : date
"""
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType

ROOT = Path(__file__).parent.parent
RAW_PATH = ROOT / "data" / "raw" / "yellow_tripdata_2024-01.parquet"
CLEANED_PATH = ROOT / "data" / "cleaned"

# Columns kept after cleaning (drops fields not used in any analysis)
KEEP_COLS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "tip_amount",
    "total_amount",
    "congestion_surcharge",
    # engineered
    "trip_duration_minutes",
    "hour_of_day",
    "day_of_week",
    "is_weekend",
    "fare_per_mile",
    "pickup_date",
]


def _normalize_types(df: DataFrame) -> DataFrame:
    """Cast columns to stable types regardless of parquet version quirks."""
    return (
        df.withColumn("PULocationID",      F.col("PULocationID").cast(LongType()))
          .withColumn("DOLocationID",      F.col("DOLocationID").cast(LongType()))
          .withColumn("passenger_count",   F.col("passenger_count").cast(DoubleType()))
          .withColumn("trip_distance",     F.col("trip_distance").cast(DoubleType()))
          .withColumn("fare_amount",       F.col("fare_amount").cast(DoubleType()))
          .withColumn("tip_amount",        F.col("tip_amount").cast(DoubleType()))
          .withColumn("total_amount",      F.col("total_amount").cast(DoubleType()))
    )


def add_features(df: DataFrame) -> DataFrame:
    """Add derived columns used in downstream SQL analyses."""
    return (
        df.withColumn(
            "trip_duration_minutes",
            (
                F.unix_timestamp("tpep_dropoff_datetime")
                - F.unix_timestamp("tpep_pickup_datetime")
            )
            / 60.0,
        )
        .withColumn("hour_of_day", F.hour("tpep_pickup_datetime"))
        .withColumn("day_of_week", F.dayofweek("tpep_pickup_datetime"))
        .withColumn(
            "is_weekend",
            F.when(F.col("day_of_week").isin(1, 7), 1).otherwise(0),
        )
        .withColumn(
            "fare_per_mile",
            F.when(
                F.col("trip_distance") > 0,
                F.col("fare_amount") / F.col("trip_distance"),
            ).otherwise(None),
        )
        .withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
    )


def apply_quality_filters(df: DataFrame) -> DataFrame:
    """Remove invalid, corrupt, and extreme-outlier rows."""
    return (
        df.filter(F.col("tpep_pickup_datetime").isNotNull())
        .filter(F.col("tpep_dropoff_datetime").isNotNull())
        .filter(F.col("PULocationID").isNotNull())
        .filter(F.col("DOLocationID").isNotNull())
        # Remove TLC "unknown" zones
        .filter(~F.col("PULocationID").isin(264, 265))
        .filter(~F.col("DOLocationID").isin(264, 265))
        # Passenger sanity
        .filter(F.col("passenger_count") >= 1)
        # Distance sanity
        .filter(F.col("trip_distance") > 0)
        .filter(F.col("trip_distance") <= 100)
        # Fare sanity
        .filter(F.col("fare_amount") > 0)
        .filter(F.col("fare_amount") <= 500)
        .filter(F.col("total_amount") > 0)
        # Duration sanity
        .filter(F.col("trip_duration_minutes").between(1, 720))
        # Keep only the target calendar month
        .filter(F.col("pickup_date").between("2024-01-01", "2024-01-31"))
        .dropDuplicates()
    )


def clean_trips(spark: SparkSession) -> DataFrame:
    """Full cleaning pipeline: load raw parquet, clean, save, return DataFrame."""
    print("--- Cleaning ---")
    print(f"  [load] {RAW_PATH.name}")
    raw = spark.read.parquet(str(RAW_PATH))
    raw = _normalize_types(raw)
    raw_count = raw.count()
    print(f"  [info] Raw rows : {raw_count:>10,}")

    enriched = add_features(raw)
    clean = apply_quality_filters(enriched).select(KEEP_COLS)

    clean_count = clean.count()
    removed = raw_count - clean_count
    pct = removed / raw_count * 100
    print(f"  [info] Clean rows: {clean_count:>10,}  (removed {removed:,} = {pct:.1f}%)")

    print(f"  [save] Writing cleaned parquet -> {CLEANED_PATH}")
    clean.write.mode("overwrite").parquet(str(CLEANED_PATH))
    print("  [done] Cleaned data saved")

    return clean
