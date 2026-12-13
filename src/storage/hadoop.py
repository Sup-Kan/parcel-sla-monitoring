"""Hadoop FileSystem helpers used by the batch pipelines."""

from __future__ import annotations

import json
import os
import shutil
import tempfile
import uuid
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

TABLE_NAMES = ("hub", "parcel", "tracking")
LOCAL_MIRROR_MARKER = ".project16_local_hdfs_mirror.json"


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


def default_local_output_dir(component: str, remote_output_dir: str | Path) -> Path:
    """Choose a local results path named after the scale in the HDFS output URI."""
    remote_path = urlparse(str(remote_output_dir)).path.rstrip("/")
    scale = remote_path.rsplit("/", 1)[-1] or "default"
    return Path("results") / component / scale


def mirror_hdfs_tree_to_local(
    spark,
    remote_dir: str | Path,
    local_dir: str | Path,
    *,
    include: list[str] | tuple[str, ...] | None = None,
) -> Path:
    """Copy an HDFS result tree to a managed local folder, replacing prior mirrors safely."""
    source_fs, source_path = _fs(spark, remote_dir)
    if not source_fs.exists(source_path):
        raise FileNotFoundError(f"Không tìm thấy output HDFS để mirror: {as_uri(remote_dir)}")
    if not source_fs.getFileStatus(source_path).isDirectory():
        raise NotADirectoryError(f"Output HDFS phải là thư mục: {as_uri(remote_dir)}")

    destination = Path(local_dir).expanduser().resolve()
    if destination == Path(destination.anchor):
        raise ValueError("Không thể dùng thư mục gốc ổ đĩa làm local output.")
    marker = destination / LOCAL_MIRROR_MARKER
    if destination.exists() and not marker.is_file():
        raise ValueError(
            f"Local output đã tồn tại nhưng không phải thư mục mirror do PROJECT 16 quản lý: {destination}"
        )
    destination.parent.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(prefix="p16-hdfs-local-") as temporary:
        staged = Path(temporary) / "output"
        staged.mkdir()

        def copy_directory(remote_path, local_path: Path, allowed: set[str] | None = None) -> None:
            statuses = list(source_fs.listStatus(remote_path))
            if allowed is not None:
                statuses = [status for status in statuses if status.getPath().getName() in allowed]
                found = {status.getPath().getName() for status in statuses}
                missing = allowed - found
                if missing:
                    raise FileNotFoundError(
                        f"Thiếu output trên HDFS {as_uri(remote_dir)}: {', '.join(sorted(missing))}"
                    )
            for status in statuses:
                name = status.getPath().getName()
                local_path_item = local_path / name
                if status.isDirectory():
                    local_path_item.mkdir(parents=True, exist_ok=True)
                    copy_directory(status.getPath(), local_path_item)
                else:
                    source_fs.copyToLocalFile(
                        False, status.getPath(), _jpath(spark, local_path_item)
                    )

        copy_directory(source_path, staged, set(include) if include is not None else None)
        (staged / LOCAL_MIRROR_MARKER).write_text(
            json.dumps({"source": as_uri(remote_dir)}, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )

        backup = None
        if destination.exists():
            backup = destination.with_name(f".{destination.name}.backup-{uuid.uuid4().hex}")
            os.replace(destination, backup)
        try:
            shutil.move(str(staged), str(destination))
        except Exception:
            if backup is not None and backup.exists() and not destination.exists():
                os.replace(backup, destination)
            raise
        if backup is not None:
            shutil.rmtree(backup, ignore_errors=True)
    return destination

