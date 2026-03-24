"""Run SQL analyses on cleaned NYC Taxi data using Spark SQL.

Each .sql file in sql/ is loaded, executed against two registered views:
  - trips  : cleaned trip records with engineered features
  - zones  : TLC taxi zone lookup (LocationID, Borough, Zone, service_zone)

Results are collected to pandas and saved as individual CSV files under outputs/.
"""
from pathlib import Path

import pandas as pd
from pyspark.sql import SparkSession

ROOT = Path(__file__).parent.parent
SQL_DIR = ROOT / "sql"
OUTPUT_DIR = ROOT / "outputs"
CLEANED_PATH = ROOT / "data" / "cleaned"
ZONE_PATH = ROOT / "data" / "lookup" / "taxi_zone_lookup.csv"

# (sql_filename, output_csv_stem)
ANALYSES = [
    ("01_zone_demand.sql", "zone_demand"),
    ("02_hourly_patterns.sql", "hourly_patterns"),
    ("03_fare_anomalies.sql", "fare_anomalies"),
    ("04_route_analysis.sql", "route_analysis"),
    ("05_daily_summary.sql", "daily_summary"),
]


def _load_sql(filename: str) -> str:
    return (SQL_DIR / filename).read_text(encoding="utf-8").strip()


def run_analyses(spark: SparkSession) -> None:
    """Register views, execute each SQL query, and save CSV outputs."""
    OUTPUT_DIR.mkdir(exist_ok=True)

    print("--- SQL Analyses ---")

    # Register trips view
    print(f"  [load] cleaned trips from {CLEANED_PATH}")
    trips = spark.read.parquet(str(CLEANED_PATH))
    trips.createOrReplaceTempView("trips")
    trip_count = trips.count()
    print(f"  [info] Trips in view: {trip_count:,}")

    # Register zones view
    print(f"  [load] zone lookup from {ZONE_PATH.name}")
    zones = (
        spark.read.option("header", "true")
        .option("inferSchema", "true")
        .csv(str(ZONE_PATH))
    )
    zones.createOrReplaceTempView("zones")

    # Execute analyses
    for sql_file, output_name in ANALYSES:
        print(f"\n  [sql]  {sql_file}")
        sql = _load_sql(sql_file)
        result_df = spark.sql(sql)

        # Collect to pandas for clean single-file CSV output
        result_pd: pd.DataFrame = result_df.toPandas()
        out_path = OUTPUT_DIR / f"{output_name}.csv"
        result_pd.to_csv(out_path, index=False)

        print(f"  [out]  {output_name}.csv — {len(result_pd):,} rows")
        print(result_df.limit(3).toPandas().to_string(index=False))
