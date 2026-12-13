"""Hadoop FileSystem helpers used by the batch pipelines."""

from __future__ import annotations

import json
import os
import shutil
import tempfile
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

TABLE_NAMES = ("hub", "parcel", "tracking")


def as_uri(value: str | Path) -> str:
    raw = str(value)
    parsed = urlparse(raw)
    if parsed.scheme and not (len(parsed.scheme) == 1 and len(raw) > 2 and raw[1] == ":"):
        return raw.rstrip("/")
    return Path(raw).resolve().as_uri().rstrip("/")


def join_uri(base: str | Path, *parts: str) -> str:
    return as_uri(base) + "/" + "/".join(part.strip("/") for part in parts)


def paths_overlap(left: str | Path, right: str | Path) -> bool:
    a, b = urlparse(as_uri(left)), urlparse(as_uri(right))
    if (a.scheme.lower(), a.netloc.lower()) != (b.scheme.lower(), b.netloc.lower()):
        return False
    ap, bp = a.path.rstrip("/"), b.path.rstrip("/")
    return ap == bp or ap.startswith(bp + "/") or bp.startswith(ap + "/")


def _jpath(spark, value: str | Path):
    return spark._jvm.org.apache.hadoop.fs.Path(as_uri(value))


def _fs(spark, value: str | Path):
    path = _jpath(spark, value)
    return path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()), path


def exists(spark, value: str | Path) -> bool:
    fs, path = _fs(spark, value)
    return bool(fs.exists(path))


def delete(spark, value: str | Path) -> None:
    fs, path = _fs(spark, value)
    if fs.exists(path):
        fs.delete(path, True)


def mkdirs(spark, value: str | Path) -> None:
    fs, path = _fs(spark, value)
    fs.mkdirs(path)


def list_names(spark, value: str | Path) -> list[str]:
    fs, path = _fs(spark, value)
    if not fs.exists(path):
        return []
    return [status.getPath().getName() for status in fs.listStatus(path)]


def write_text(spark, value: str | Path, content: str) -> None:
    descriptor, filename = tempfile.mkstemp(prefix="project16-marker-")
    os.close(descriptor)
    local = Path(filename)
    try:
        local.write_text(content, encoding="utf-8")
        fs, remote = _fs(spark, value)
        fs.copyFromLocalFile(False, True, _jpath(spark, local), remote)
    finally:
        local.unlink(missing_ok=True)


def write_json(spark, value: str | Path, payload: dict[str, Any]) -> None:
    write_text(spark, value, json.dumps(payload, ensure_ascii=False, indent=2, default=str) + "\n")


def prepare_hdfs_inputs(spark, data_dir: str | Path, output_dir: str | Path) -> tuple[str, Path]:
    """Stage timestamps to Spark-compatible Parquet and place the stage on HDFS."""
    data_uri = as_uri(data_dir)
    output_uri = as_uri(output_dir)
    local_root = Path(tempfile.mkdtemp(prefix="project16-stage-"))
    local_data = local_root / "raw"
    local_stage = local_root / "stage"
    local_data.mkdir()
    local_stage.mkdir()
    try:
        input_fs, _ = _fs(spark, data_uri)
        for table in TABLE_NAMES:
            source_uri = join_uri(data_uri, f"{table}.parquet")
            if urlparse(data_uri).scheme == "file":
                source = Path(data_dir) / f"{table}.parquet"
                if not source.is_file():
                    raise FileNotFoundError(f"Không tìm thấy dữ liệu đầu vào: {source_uri}")
                shutil.copy2(source, local_data / f"{table}.parquet")
            else:
                source_path = _jpath(spark, source_uri)
                if not input_fs.exists(source_path):
                    raise FileNotFoundError(f"Không tìm thấy dữ liệu đầu vào: {source_uri}")
                input_fs.copyToLocalFile(False, source_path, _jpath(spark, local_data / f"{table}.parquet"))

        from cleaning.schema import stage_spark_compatible_inputs

        stage_spark_compatible_inputs(local_data, local_stage)
        remote_stage = join_uri(output_uri, "_spark_compatible_input")
        delete(spark, remote_stage)
        mkdirs(spark, remote_stage)
        output_fs, _ = _fs(spark, remote_stage)
        for table in TABLE_NAMES:
            output_fs.copyFromLocalFile(
                False,
                True,
                _jpath(spark, local_stage / f"{table}.parquet"),
                _jpath(spark, join_uri(remote_stage, f"{table}.parquet")),
            )
        return remote_stage, local_root
    except Exception:
        shutil.rmtree(local_root, ignore_errors=True)
        raise


def spark_path(spark, value: str | Path) -> str:
    """Return a Hadoop-compatible path and validate that the filesystem can resolve it."""
    fs, path = _fs(spark, value)
    return fs.makeQualified(path).toString()


def write_local_to_hdfs(spark, local_file: Path, remote_file: str | Path) -> None:
    fs, remote = _fs(spark, remote_file)
    # PyArrow output lives under the OneDrive project path, which contains spaces
    # and Vietnamese characters. Use a short ASCII staging path for Hadoop CLI APIs.
    with tempfile.TemporaryDirectory(prefix="p16-hdfs-") as temporary:
        safe_local = Path(temporary) / local_file.name
        shutil.copy2(local_file, safe_local)
        fs.copyFromLocalFile(False, True, _jpath(spark, safe_local), remote)

