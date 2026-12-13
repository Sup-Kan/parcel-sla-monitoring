#!/usr/bin/env python3
"""Inspect the active Python/Spark/Hadoop configuration before running pipelines."""

from __future__ import annotations

import os
import platform
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import pyspark


def main() -> int:
    print(f"Python: {platform.python_version()} ({sys.executable})")
    print(f"PySpark: {pyspark.__version__} at {pyspark.__file__}")
    print(f"JAVA_HOME: {os.getenv('JAVA_HOME', '(unset)')}")
    print(f"HADOOP_HOME: {os.getenv('HADOOP_HOME', '(unset)')}")
    print(f"HADOOP_CONF_DIR: {os.getenv('HADOOP_CONF_DIR', '(unset)')}")
    print(f"HDFS_DEFAULT_FS: {os.getenv('HDFS_DEFAULT_FS', 'hdfs://localhost:9000')}")
    jar_dir = Path(pyspark.__file__).resolve().parent / "jars"
    client_jars = sorted(p.name for p in jar_dir.glob("hadoop-client-*-3.*.jar"))
    print(f"Bundled Hadoop client jars: {', '.join(client_jars) if client_jars else 'not found'}")
    if pyspark.__version__ != "3.5.3":
        print("ERROR: PROJECT_16 requires PySpark 3.5.3.")
        return 2
    hadoop = os.getenv("HADOOP_HOME")
    if not hadoop or not os.path.isdir(os.path.join(hadoop, "share", "hadoop", "common")):
        print("WARNING: HADOOP_HOME has no share/hadoop/common directory; it may contain only winutils.dll/exe, not the HDFS server binaries.")
        print("Hadoop server version: unavailable; set HADOOP_HOME to a full Hadoop distribution.")
        return 0
    command_name = "hadoop.cmd" if os.name == "nt" else "hadoop"
    command = Path(hadoop) / "bin" / command_name
    if not command.is_file():
        print(f"WARNING: Hadoop CLI not found at {command}")
        return 0
    try:
        environment = os.environ.copy()
        environment.setdefault("HADOOP_LOG_DIR", str(Path(tempfile.gettempdir()) / "project16-hadoop-logs"))
        Path(environment["HADOOP_LOG_DIR"]).mkdir(parents=True, exist_ok=True)
        if not environment.get("JAVA_HOME") and shutil.which("java"):
            print("JAVA_HOME is unset; Java is available on PATH.")
        result = subprocess.run([str(command), "version"], capture_output=True, timeout=20, check=False, env=environment)
        combined = ((result.stdout or b"") + (result.stderr or b"")).decode("utf-8", errors="replace")
        first = next((line.strip() for line in combined.splitlines() if "Hadoop " in line), "")
        print(f"Hadoop CLI: {first or 'version command returned no version'}")
        if result.returncode:
            print("WARNING: Hadoop CLI did not return successfully; inspect JAVA_HOME and Hadoop logs before starting HDFS.")
    except (OSError, subprocess.TimeoutExpired) as exc:
        print(f"WARNING: Could not inspect Hadoop CLI: {exc}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
