"""Shared pytest fixtures for PySpark unit tests."""
import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    """Single SparkSession reused across all tests in the session."""
    session = (
        SparkSession.builder.master("local[1]")
        .appName("taxi-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
