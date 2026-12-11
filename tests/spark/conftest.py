"""Fixtures for the tests that need a local Spark session with Delta Lake.

Run them with ``uv run --group spark pytest -m spark``. They need a JDK 17 or 21,
and on the first run they download the Delta jars from Maven Central.
"""

from __future__ import annotations

import uuid

import pytest


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    """Local Spark session with Delta Lake.

    Everything it writes goes under a temporary directory: in WSL the repository
    is mounted read-only.
    """
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    tmp = tmp_path_factory.mktemp("spark")
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("databricks-history-tracking-tests")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.warehouse.dir", str(tmp / "warehouse"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.databricks.delta.snapshotPartitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def new_schema(spark):
    """Creates schemas with unique names, so each test starts from empty tables."""

    def create(prefix: str = "test") -> str:
        name = f"{prefix}_{uuid.uuid4().hex[:8]}"
        spark.sql(f"CREATE SCHEMA spark_catalog.{name}")
        return name

    return create
