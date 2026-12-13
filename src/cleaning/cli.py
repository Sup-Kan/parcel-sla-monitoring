"""Command-line interface for the F01 cleaning pipeline."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .pipeline import run_clean
from storage.hadoop import default_local_output_dir

PROJECT_DIR = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG = PROJECT_DIR / "configs" / "audit_config.json"


def main() -> int:
    parser = argparse.ArgumentParser(
        description="F01: validate, deduplicate and prepare logistics Clean data with PySpark"
    )
    parser.add_argument("--data-dir", default="data", help="Thư mục local hoặc URI HDFS chứa hub/parcel/tracking.parquet.")
    parser.add_argument("--output-dir", default="hdfs://localhost:9000/project16/clean/L")
    parser.add_argument("--local-output-dir", default=None, help="Thư mục local nhận bản sao kết quả; mặc định results/F01/<scale>.")
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--app-name", default="PROJECT_16_F01_Clean")
    args = parser.parse_args()
    local_output_dir = args.local_output_dir or default_local_output_dir("F01", args.output_dir)
    try:
        result = run_clean(args.data_dir, args.output_dir, args.config, args.app_name, local_output_dir)
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        print(f"F01 CLEAN ERROR: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result["tables"], ensure_ascii=False, indent=2))
    if "join" in result:
        print(json.dumps({"join": result["join"]}, ensure_ascii=False, indent=2))
    print(f"Summary: {args.output_dir.rstrip('/')}/clean_summary.json")
    print(f"Local mirror: {local_output_dir}")
    return 0
