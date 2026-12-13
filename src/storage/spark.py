"""Resource-aware Spark session defaults for this 16-core, 8-GB workstation."""

from __future__ import annotations

import os
from pathlib import Path
import sys

import pyspark
from pyspark.sql import SparkSession


def _short_windows_path(path: str | Path) -> str:
    value = str(path)
    if os.name == "nt" and (" " in value or not value.isascii()):
        try:
            import ctypes

            buffer = ctypes.create_unicode_buffer(32768)
            length = ctypes.windll.kernel32.GetShortPathNameW(value, buffer, len(buffer))
            if length:
                return buffer.value
        except (AttributeError, OSError):
            pass
    return value


def _ensure_spark_paths() -> None:
    """Use Windows 8.3 paths for Spark and Python workers under spaced project paths."""
    if not os.getenv("SPARK_HOME"):
        os.environ["SPARK_HOME"] = _short_windows_path(Path(pyspark.__file__).resolve().parent)
    if os.name == "nt" and not os.getenv("PYSPARK_PYTHON"):
        python = _short_windows_path(sys.executable)
        os.environ["PYSPARK_PYTHON"] = python
        os.environ.setdefault("PYSPARK_DRIVER_PYTHON", python)


def create_spark(app_name: str, *, kafka: bool = False) -> SparkSession:
    _ensure_spark_paths()
    master = os.getenv("SPARK_MASTER_URL", "local[4]")
    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.compression.codec", "gzip")
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "1g"))
        .config("spark.driver.host", os.getenv("SPARK_DRIVER_HOST", "127.0.0.1"))
        .config("spark.driver.bindAddress", os.getenv("SPARK_DRIVER_BIND_ADDRESS", "127.0.0.1"))
        .config("spark.executor.memory", os.getenv("SPARK_EXECUTOR_MEMORY", "768m"))
        .config("spark.executor.cores", os.getenv("SPARK_EXECUTOR_CORES", "2"))
        .config("spark.cores.max", os.getenv("SPARK_CORES_MAX", "4"))
        .config("spark.pyspark.python", os.getenv("PYSPARK_PYTHON", sys.executable))
        .config("spark.pyspark.driver.python", os.getenv("PYSPARK_DRIVER_PYTHON", sys.executable))
        .config("spark.hadoop.fs.defaultFS", os.getenv("HDFS_DEFAULT_FS", "hdfs://localhost:9000"))
        .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"))
    )
    if kafka:
        version = os.getenv("SPARK_VERSION", "3.5.3")
        builder = builder.config(
            "spark.jars.packages",
            f"org.apache.spark:spark-sql-kafka-0-10_2.12:{version}",
        )
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("WARN")
    return session
