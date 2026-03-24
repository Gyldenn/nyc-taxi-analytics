"""Unit tests for cleaning and feature-engineering functions.

Tests use small in-memory DataFrames — no files on disk required.
Each test covers one specific assertion about the cleaning logic,
making failures easy to diagnose.
"""
import sys
from datetime import datetime
from pathlib import Path

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StructField,
    StructType,
    TimestampType,
)

# Import from src/
sys.path.insert(0, str(Path(__file__).parent.parent / "src"))
from clean import add_features, apply_quality_filters


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_SCHEMA = StructType(
    [
        StructField("tpep_pickup_datetime", TimestampType(), True),
        StructField("tpep_dropoff_datetime", TimestampType(), True),
        StructField("passenger_count", DoubleType(), True),
        StructField("trip_distance", DoubleType(), True),
        StructField("PULocationID", LongType(), True),
        StructField("DOLocationID", LongType(), True),
        StructField("fare_amount", DoubleType(), True),
        StructField("tip_amount", DoubleType(), True),
        StructField("total_amount", DoubleType(), True),
        StructField("congestion_surcharge", DoubleType(), True),
        StructField("VendorID", LongType(), True),
        StructField("payment_type", LongType(), True),
    ]
)

# A single valid row used as the baseline for perturbation tests
_VALID = (
    datetime(2024, 1, 15, 10, 0, 0),   # pickup
    datetime(2024, 1, 15, 10, 20, 0),  # dropoff (20 min)
    2.0,   # passengers
    4.5,   # distance miles
    100,   # PULocationID
    200,   # DOLocationID
    14.5,  # fare
    2.0,   # tip
    19.8,  # total
    2.75,  # congestion_surcharge
    1,     # VendorID
    1,     # payment_type
)


def _df(spark, rows):
    return spark.createDataFrame(rows, _SCHEMA)


# ---------------------------------------------------------------------------
# add_features
# ---------------------------------------------------------------------------

class TestAddFeatures:

    def test_trip_duration_minutes(self, spark):
        """30-minute trip should produce trip_duration_minutes = 30.0."""
        row = list(_VALID)
        row[0] = datetime(2024, 1, 15, 9, 0, 0)
        row[1] = datetime(2024, 1, 15, 9, 30, 0)
        df = add_features(_df(spark, [tuple(row)]))
        assert df.collect()[0]["trip_duration_minutes"] == 30.0

    def test_hour_of_day(self, spark):
        """Pickup at 14:xx should yield hour_of_day = 14."""
        row = list(_VALID)
        row[0] = datetime(2024, 1, 15, 14, 5, 0)
        row[1] = datetime(2024, 1, 15, 14, 25, 0)
        df = add_features(_df(spark, [tuple(row)]))
        assert df.collect()[0]["hour_of_day"] == 14

    def test_is_weekend_saturday(self, spark):
        """2024-01-06 is a Saturday — is_weekend should be 1."""
        row = list(_VALID)
        row[0] = datetime(2024, 1, 6, 10, 0, 0)
        row[1] = datetime(2024, 1, 6, 10, 20, 0)
        df = add_features(_df(spark, [tuple(row)]))
        assert df.collect()[0]["is_weekend"] == 1

    def test_is_weekend_sunday(self, spark):
        """2024-01-07 is a Sunday — is_weekend should be 1."""
        row = list(_VALID)
        row[0] = datetime(2024, 1, 7, 10, 0, 0)
        row[1] = datetime(2024, 1, 7, 10, 20, 0)
        df = add_features(_df(spark, [tuple(row)]))
        assert df.collect()[0]["is_weekend"] == 1

    def test_is_weekday_monday(self, spark):
        """2024-01-08 is a Monday — is_weekend should be 0."""
        row = list(_VALID)
        row[0] = datetime(2024, 1, 8, 10, 0, 0)
        row[1] = datetime(2024, 1, 8, 10, 20, 0)
        df = add_features(_df(spark, [tuple(row)]))
        assert df.collect()[0]["is_weekend"] == 0

    def test_fare_per_mile(self, spark):
        """fare_amount=12.0, trip_distance=3.0 → fare_per_mile = 4.0."""
        row = list(_VALID)
        row[3] = 3.0   # distance
        row[6] = 12.0  # fare
        df = add_features(_df(spark, [tuple(row)]))
        assert abs(df.collect()[0]["fare_per_mile"] - 4.0) < 1e-6

    def test_fare_per_mile_null_on_zero_distance(self, spark):
        """Zero distance should yield NULL fare_per_mile (not divide by zero)."""
        row = list(_VALID)
        row[3] = 0.0   # distance = 0
        df = add_features(_df(spark, [tuple(row)]))
        assert df.collect()[0]["fare_per_mile"] is None


# ---------------------------------------------------------------------------
# apply_quality_filters  (must run add_features first to get the derived cols)
# ---------------------------------------------------------------------------

def _clean(spark, rows):
    """Helper: add features then apply filters."""
    return apply_quality_filters(add_features(_df(spark, rows)))


class TestQualityFilters:

    def test_valid_row_passes(self, spark):
        assert _clean(spark, [_VALID]).count() == 1

    def test_negative_fare_removed(self, spark):
        row = list(_VALID)
        row[6] = -5.0  # negative fare
        assert _clean(spark, [row]).count() == 0

    def test_zero_distance_removed(self, spark):
        row = list(_VALID)
        row[3] = 0.0
        assert _clean(spark, [row]).count() == 0

    def test_extreme_distance_removed(self, spark):
        row = list(_VALID)
        row[3] = 150.0  # > 100 mi
        assert _clean(spark, [row]).count() == 0

    def test_zero_passengers_removed(self, spark):
        row = list(_VALID)
        row[2] = 0.0
        assert _clean(spark, [row]).count() == 0

    def test_unknown_pu_zone_removed(self, spark):
        row = list(_VALID)
        row[4] = 264  # TLC "unknown" zone
        assert _clean(spark, [row]).count() == 0

    def test_unknown_do_zone_removed(self, spark):
        row = list(_VALID)
        row[5] = 265
        assert _clean(spark, [row]).count() == 0

    def test_out_of_month_removed(self, spark):
        """Trip pickup in December 2023 should be excluded."""
        row = list(_VALID)
        row[0] = datetime(2023, 12, 31, 23, 55, 0)
        row[1] = datetime(2024, 1, 1, 0, 10, 0)
        assert _clean(spark, [row]).count() == 0

    def test_very_short_trip_removed(self, spark):
        """Trip < 1 minute should be removed."""
        row = list(_VALID)
        row[0] = datetime(2024, 1, 15, 10, 0, 0)
        row[1] = datetime(2024, 1, 15, 10, 0, 30)  # 30 seconds
        assert _clean(spark, [row]).count() == 0

    def test_duplicate_rows_deduplicated(self, spark):
        """Three identical rows should collapse to 1 after dropDuplicates."""
        rows = [_VALID, _VALID, _VALID]
        assert _clean(spark, rows).count() == 1

    def test_distinct_valid_rows_all_pass(self, spark):
        """Two distinct valid rows should both survive cleaning."""
        row_a = list(_VALID)
        row_b = list(_VALID)
        row_b[4] = 101  # different PULocationID
        assert _clean(spark, [tuple(row_a), tuple(row_b)]).count() == 2
