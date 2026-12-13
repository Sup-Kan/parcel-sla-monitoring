from pathlib import Path

import pytest

from generation.cli import SCALE_COUNTS
from parcel_status.pipeline import parse_as_of
from storage.hadoop import as_uri, join_uri, paths_overlap


def test_scale_sizes_match_project_memory():
    assert SCALE_COUNTS == {"S": (60_000, 500_000), "M": (300_000, 2_500_000), "L": (600_000, 5_000_000)}


def test_hdfs_paths_join_without_local_path_semantics():
    assert join_uri("hdfs://localhost:9000/project16/raw/L", "tracking.parquet") == (
        "hdfs://localhost:9000/project16/raw/L/tracking.parquet"
    )


def test_local_path_is_qualified_for_hadoop_filesystem(tmp_path: Path):
    assert as_uri(tmp_path).startswith("file:")


def test_hdfs_output_cannot_overlap_raw_input():
    assert paths_overlap("hdfs://nn:9000/project16/raw", "hdfs://nn:9000/project16/raw/L")
    assert not paths_overlap("hdfs://nn:9000/project16/raw/L", "hdfs://nn:9000/project16/clean/L")


def test_local_output_may_not_replace_input(tmp_path: Path):
    assert paths_overlap(tmp_path / "raw", tmp_path / "raw" / "clean")


def test_as_of_requires_timezone():
    assert parse_as_of("2026-12-12T12:00:00Z").utcoffset().total_seconds() == 0
    with pytest.raises(ValueError, match="zona"):
        parse_as_of("2026-12-12T12:00:00")
