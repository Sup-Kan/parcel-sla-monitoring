#!/usr/bin/env python3
"""CLI and orchestration for auditing the logistics Parquet dataset."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

try:
    import duckdb
except ImportError:  # pragma: no cover - dependency guard
    print(
        "Thieu thu vien duckdb. Cai dat bang lenh: python -m pip install duckdb",
        file=sys.stderr,
    )
    raise SystemExit(2)

from audit.common import (
    DEFAULT_DATA_DIR, DEFAULT_OUTPUT_DIR, EXAMPLE_CONFIG, load_config,
    sql_literal, validate_config, write_json,
)
from audit.schema_checks import run_schema_checks, validate_required_files
from audit.event_checks import run_event_checks, run_distribution_checks
from audit.sla_checks import run_sla_checks
from audit.report import write_text_report


def run_audit(
    data_dir: Path,
    output_dir: Path,
    config: dict[str, Any],
    memory_limit: str | None = None,
    threads: int | None = None,
    temp_dir: Path | None = None,
) -> dict[str, Any]:
    paths = validate_required_files(data_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(database=":memory:")
    try:
        if memory_limit:
            con.execute(f"SET memory_limit = {sql_literal(memory_limit)}")
        if threads is not None:
            if threads < 1:
                raise ValueError("--threads phai la so nguyen >= 1.")
            con.execute(f"SET threads = {int(threads)}")
        if temp_dir:
            temp_dir.mkdir(parents=True, exist_ok=True)
            con.execute(f"SET temp_directory = {sql_literal(temp_dir)}")

        schema_results = run_schema_checks(con, data_dir, paths, config, output_dir)
        event_results = run_event_checks(con, config, output_dir)
        sla_results = run_sla_checks(
            con, config, output_dir,
            schema_results["duplicates"], schema_results["duplicate_denominators"],
            schema_results["foreign_keys"], schema_results["foreign_key_denominators"],
            schema_results["nulls"],
            schema_results["counts"], schema_results["domains"],
            event_results["transition_result"], event_results["late_events"],
            event_results["time_comparable_events"],
        )
        distribution_results = run_distribution_checks(
            con, event_results["event_count_distribution"],
            event_results["high_event_parcel_count"], schema_results["counts"],
            schema_results["nulls"], output_dir,
        )

        schema = schema_results["schema"]
        counts = schema_results["counts"]
        scale = schema_results["scale"]
        nulls = schema_results["nulls"]
        duplicates = schema_results["duplicates"]
        duplicate_denominators = schema_results["duplicate_denominators"]
        foreign_keys = schema_results["foreign_keys"]
        foreign_key_denominators = schema_results["foreign_key_denominators"]
        domains = schema_results["domains"]
        value_ranges = schema_results["value_ranges"]
        late_threshold = event_results["late_threshold"]
        late_events = event_results["late_events"]
        time_comparable_events = event_results["time_comparable_events"]
        ingest_before_event = event_results["ingest_before_event"]
        event_before_created = event_results["event_before_created"]
        transition_result = event_results["transition_result"]
        sla = sla_results["sla"]
        sla_consistency = sla_results["sla_consistency"]
        observed_rates = sla_results["observed_rates"]
        service_distribution = distribution_results["service_distribution"]
        event_status_distribution = distribution_results["event_status_distribution"]
        final_status_distribution = distribution_results["final_status_distribution"]
        bucket_counts = distribution_results["bucket_counts"]
        transition_configured = event_results["transition_configured"]

        report: dict[str, Any] = {
            "generated_at": datetime.now().astimezone().isoformat(),
            "data_dir": str(data_dir),
            "output_dir": str(output_dir),
            "engine": f"DuckDB {duckdb.__version__}",
            "input_files": {key: str(value) for key, value in paths.items()},
            "schema": schema,
            "scale_name": schema_results["scale_name"],
            "scale": scale,
            # Legacy field retained for callers that need the L comparison.
            "scale_L": schema_results["scale_L"],
            "row_counts": counts,
            "nulls": nulls,
            "duplicates": {
                "denominators": duplicate_denominators,
                "definition": {
                    "primary_keys": "hub_id, parcel_id, event_id: duplicate groups and excess rows (count - 1); NULL keys are checked separately.",
                    "tracking_natural_key": "parcel_id + hub_id + event_time + status; rows with NULL in any of these four columns are excluded.",
                },
                "metrics": duplicates,
                "detail_files": {
                    "duplicate_event_id_rows": str(output_dir / "duplicate_event_id_rows.csv"),
                    "duplicate_natural_key_rows": str(output_dir / "duplicate_natural_key_rows.csv"),
                },
            },
            "foreign_keys_invalid_rows": foreign_keys,
            "foreign_key_denominators": foreign_key_denominators,
            "domains": domains,
            "observed_rates": observed_rates,
            "value_range_checks": value_ranges,
            "time_checks": {
                "late_threshold_minutes": late_threshold,
                "late_events_detail_file": str(output_dir / "late_tracking_events.csv"),
                "late_events_over_threshold": late_events,
                "time_comparable_events": time_comparable_events,
                "ingest_before_event_rows": ingest_before_event,
                "event_before_parcel_created_rows": event_before_created,
                "definition": "Late = ingest_time - event_time > configured threshold; difference duong nho hon hoac bang nguong khong bi tinh la late.",
            },
            "service_distribution": service_distribution,
            "tracking_status_final_distribution": final_status_distribution,
            "tracking_event_count_per_parcel": bucket_counts,
            "tracking_event_status_distribution": event_status_distribution,
            "transitions": {
                **transition_result,
                "observed_transition_distribution_file": str(output_dir / "observed_status_transitions.csv"),
                "violation_detail_file": (
                    str(output_dir / "transition_violations.csv") if transition_configured else None
                ),
            },
            "sla": {**sla, "detail_file": str(output_dir / "delivered_sla_detail.csv")},
            "sla_definition_consistency": sla_consistency,
            "configuration": config,
            "generation_metadata": {
                "manifest_file": str(data_dir / "generation_manifest.json"),
                "ground_truth_file": str(data_dir / "ground_truth.csv"),
                "present": (data_dir / "generation_manifest.json").is_file()
                    and (data_dir / "ground_truth.csv").is_file(),
            },
            "limitations": (
                ([
                    "Khong co manifest/ground truth nen chi tinh duoc ty le quan sat, khong xac minh duoc ty le loi generator co chu dich tao."
                ] if not ((data_dir / "generation_manifest.json").is_file()
                          and (data_dir / "ground_truth.csv").is_file()) else [])
                + ([] if transition_configured else [
                    "Khong ket luan transition sai khi allowed_transitions chua duoc cau hinh."
                ])
                + ([] if config.get("sla_hours_by_service") else [
                    "Khong kiem tra mapping SLA 24/48/72 gio neu sla_hours_by_service chua duoc cau hinh."
                ])
                + [
                "Cac danh muc region/service_type/status trong tu dien la gia tri quan sat; can allowlist trong config de bien thanh rang buoc nghiep vu.",
                "Duplicate theo event_id va natural key la hai dinh nghia khac nhau va co the chong lap; khong cong chung de tao mot tong duplicate.",
                "Timestamp duoc audit theo instant co timezone; chuyen sang Asia/Ho_Chi_Minh khi hien thi theo quy uoc du an.",
                "DuckDB TIMESTAMP WITH TIME ZONE co do phan giai microsecond; neu event_time thuc su khac nhau chi o muc nanosecond, thu tu co the mat do phan giai nay.",
                "Transition va final state bo qua tracking rows co event_time NULL; cac dong nay van nam trong null report va event-count report.",
                "Event-count buckets dem theo parcel_id duy nhat, khong NULL; cac parcel row co parcel_id NULL duoc loai khoi buckets.",
                "SLA loai parcel_id NULL va cac parcel_id bi trung de tranh nhan ban ket qua hoac chon promised_time khong duy nhat.",
                ]
            ),
        }
        write_json(output_dir / "audit_report.json", report)
        write_text_report(output_dir / "audit_summary.txt", report)
        return report
    finally:
        con.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Audit hub.parquet, parcel.parquet va tracking.parquet cho scale S/M/L."
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=DEFAULT_DATA_DIR,
        help="Thu muc chua ba file Parquet (mac dinh: <project-root>/data).",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="Thu muc ghi report/CSV (mac dinh: <project-root>/audit_output).",
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=None,
        help="JSON cau hinh allowlist, transition, SLA va nguong tre.",
    )
    parser.add_argument(
        "--write-example-config",
        type=Path,
        default=None,
        metavar="PATH",
        help="Ghi file JSON config mau vao PATH roi thoat.",
    )
    parser.add_argument("--memory-limit", default=None, help="Gioi han RAM DuckDB, vi du 4GB.")
    parser.add_argument("--threads", type=int, default=None, help="So luong CPU threads DuckDB.")
    parser.add_argument("--temp-dir", type=Path, default=None, help="Thu muc tam tren dia khi DuckDB can spill.")
    return parser


def main() -> int:
    args = build_parser().parse_args()

    if args.write_example_config:
        args.write_example_config.parent.mkdir(parents=True, exist_ok=True)
        args.write_example_config.write_text(
            json.dumps(EXAMPLE_CONFIG, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        print(f"Da tao config mau: {args.write_example_config}")
        return 0

    config = load_config(args.config)
    validate_config(config)
    data_dir = args.data_dir.resolve()
    output_dir = (args.output_dir or DEFAULT_OUTPUT_DIR).resolve()

    report = run_audit(
        data_dir=data_dir,
        output_dir=output_dir,
        config=config,
        memory_limit=args.memory_limit,
        threads=args.threads,
        temp_dir=args.temp_dir.resolve() if args.temp_dir else None,
    )

    print(f"Audit hoan tat. Bao cao: {output_dir / 'audit_summary.txt'}")
    print(f"JSON: {output_dir / 'audit_report.json'}")
    print(f"Scale: {report['scale_name']}")
    for table, result in report["scale"].items():
        print(f"{table}: {result['actual']:,}/{result['target']:,} - {result['status']}")
    if not report["transitions"]["configured"]:
        print("Luu y: chua kiem tra transition vi config chua co allowed_transitions.")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (FileNotFoundError, ValueError, OSError, json.JSONDecodeError) as exc:
        print(f"AUDIT ERROR: {exc}", file=sys.stderr)
        raise SystemExit(1)
