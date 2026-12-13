#!/usr/bin/env python3
"""Copy generated raw tables and audit metadata from local Parquet into HDFS."""

from __future__ import annotations

import argparse
from pathlib import Path

from storage.hadoop import mkdirs, write_local_to_hdfs
from storage.spark import create_spark


def main() -> int:
    parser = argparse.ArgumentParser(description="Upload generated tables to the Project 16 HDFS raw zone")
    parser.add_argument("--input", type=Path, default=Path("data"))
    parser.add_argument("--hdfs", default="hdfs://localhost:9000/project16/raw/L")
    args = parser.parse_args()
    for filename in ("hub.parquet", "parcel.parquet", "tracking.parquet", "ground_truth.csv", "generation_manifest.json"):
        if not (args.input / filename).is_file():
            parser.error(f"Missing generated input: {args.input / filename}")
    spark = create_spark("PROJECT_16_Upload_Raw_To_HDFS")
    try:
        mkdirs(spark, args.hdfs)
        for filename in ("hub.parquet", "parcel.parquet", "tracking.parquet", "ground_truth.csv", "generation_manifest.json"):
            write_local_to_hdfs(spark, args.input / filename, f"{args.hdfs.rstrip('/')}/{filename}")
            print(f"Uploaded {filename} -> {args.hdfs.rstrip('/')}/{filename}")
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
