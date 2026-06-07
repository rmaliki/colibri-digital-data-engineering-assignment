"""Shared pytest fixtures.

A single local SparkSession is created for the whole test session (creating one
is expensive). The session is tuned down to a single shuffle partition so the
small test datasets run fast.
"""
import os
import sys
import time

# Pin the whole process (and therefore the JVM Spark launches) to UTC so that
# naive datetimes in tests are not shifted across day boundaries.
os.environ["TZ"] = "UTC"
time.tzset()

import pytest
from pyspark.sql import SparkSession

# Make ``src`` importable without installing the package.
SRC = os.path.join(os.path.dirname(__file__), "..", "src")
sys.path.insert(0, os.path.abspath(SRC))


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("turbine-pipeline-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
