"""Command-line interface for the F02 parcel status pipeline."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .pipeline import run_f02

PROJECT_DIR = Path(__file__).resolve().parents[2]


def main() -> int:
    parser = argparse.ArgumentParser(
        description="F02: compute parcel state, late parcels and terminal exceptions at an as_of cutoff"
    )
    parser.add_argument("--f01-output-dir", type=Path, default=PROJECT_DIR / "clean_output")
    parser.add_argument("--output-dir", type=Path, default=PROJECT_DIR / "parcel_status_output")
    parser.add_argument("--as-of", required=True, help="ISO-8601 timestamp with timezone, e.g. 2026-12-12T00:00:00Z")
    parser.add_argument("--app-name", default="PROJECT_16_F02_Parcel_Status")
    args = parser.parse_args()
    try:
        result = run_f02(args.f01_output_dir, args.output_dir, args.as_of, args.app_name)
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        print(f"F02 ERROR: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2))
    print(f"Summary: {args.output_dir.resolve() / 'parcel_status_summary.json'}")
    return 0

