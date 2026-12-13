"""Command-line interface for the F02 parcel status pipeline."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .pipeline import run_f02
from storage.hadoop import default_local_output_dir

PROJECT_DIR = Path(__file__).resolve().parents[2]


def main() -> int:
    parser = argparse.ArgumentParser(
        description="F02: compute parcel state, late parcels and terminal exceptions at an as_of cutoff"
    )
    parser.add_argument("--f01-output-dir", default="hdfs://localhost:9000/project16/clean/L")
    parser.add_argument("--output-dir", default="hdfs://localhost:9000/project16/serving/L")
    parser.add_argument("--local-output-dir", default=None, help="Thư mục local nhận bản sao kết quả; mặc định results/F02/<scale>.")
    parser.add_argument("--as-of", required=True, help="ISO-8601 timestamp with timezone, e.g. 2026-12-12T00:00:00Z")
    parser.add_argument("--app-name", default="PROJECT_16_F02_Parcel_Status")
    args = parser.parse_args()
    local_output_dir = args.local_output_dir or default_local_output_dir("F02", args.output_dir)
    try:
        result = run_f02(args.f01_output_dir, args.output_dir, args.as_of, args.app_name, local_output_dir)
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        print(f"F02 ERROR: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2))
    print(f"Summary: {args.output_dir.rstrip('/')}/parcel_status_summary.json")
    print(f"Local mirror: {local_output_dir}")
    return 0

