"""Shared fixtures. Spark tests use a local Spark with Delta, never a Databricks workspace."""

import os
import shutil
import sys
import types

import pytest


def _missing_for_local_spark():
    if not (os.environ.get("JAVA_HOME") or shutil.which("java")):
        return "local Spark needs Java 17+"
    if sys.platform == "win32" and not os.environ.get("HADOOP_HOME"):
        return "local Spark on Windows needs HADOOP_HOME with winutils.exe"
    return None


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    missing = _missing_for_local_spark()
    if missing:
        # In CI a silent skip would let untested code be released.
        if os.environ.get("CI"):
            pytest.fail(missing)
        pytest.skip(missing)

    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("urlib-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )
    # The first run downloads the Delta jars from Maven Central.
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def local_session(spark):
    """Make SparkClass, which opens its session on import, pick up the local Spark.

    Import the silver modules inside tests or fixtures that depend on this one.
    """
    session_module = types.ModuleType("databricks.connect.session")
    session_module.DatabricksSession = types.SimpleNamespace(
        builder=types.SimpleNamespace(getOrCreate=lambda: spark)
    )
    connect_module = types.ModuleType("databricks.connect")
    connect_module.session = session_module
    databricks_module = types.ModuleType("databricks")
    databricks_module.connect = connect_module

    with pytest.MonkeyPatch.context() as patch:
        patch.setitem(sys.modules, "databricks", databricks_module)
        patch.setitem(sys.modules, "databricks.connect", connect_module)
        patch.setitem(sys.modules, "databricks.connect.session", session_module)
        yield spark
