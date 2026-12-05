"""The in-image tests' setup: the job modules on the path, and one small local Spark session.

These tests run inside the image (make test-spark), on its Python 3.10, with no catalog and no
service: they test the jobs' pure functions on a few rows built in the test.
"""

import sys

import pytest
from pyspark.sql import SparkSession

# Where the service mounts spark/jobs/; the tests import the job modules by name, as the jobs
# import each other.
sys.path.insert(0, "/opt/mini-lakehouse/spark/jobs")


@pytest.fixture(scope="session")
def spark():
    """One local session for every test: one core and one shuffle partition keep it small and
    fast, UTC as in the jobs, and no UI."""
    session = (
        SparkSession.builder.master("local[1]")
        .appName("spark-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()
