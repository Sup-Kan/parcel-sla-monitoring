from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .common import json_safe, write_json


def write_text_report(path: Path, report: dict[str, Any]) -> None:
    lines: list[str] = []
    scale_name = report.get("scale_name", "L")
    scale_counts = report.get("scale", report["scale_L"])
    lines.append(f"AUDIT DATASET - logistics_sim_scale_{scale_name}")
    lines.append(f"Generated: {report['generated_at']}")
    lines.append(f"Data directory: {report['data_dir']}")
    lines.append("")

    lines.append(f"1. SCALE {scale_name}")
    for table, result in scale_counts.items():
        lines.append(
            f"- {table}: {result['actual']:,} / {result['target']:,} "
            f"({result['status']}, delta {result['delta']:+,})"
        )

    lines.append("\n2. NULLS")
    for table, columns in report["nulls"].items():
        values = [f"{column}={stats['null_count']:,}" for column, stats in columns.items()]
        lines.append(f"- {table}: " + ", ".join(values))

    lines.append("\n3. DUPLICATES")
    for key, stats in report["duplicates"]["metrics"].items():
        lines.append(
            f"- {key}: groups={stats['duplicate_groups']:,}, "
            f"excess_rows={stats['excess_rows']:,}"
        )

    lines.append("\n4. FOREIGN KEYS - INVALID ROWS")
    for key, count in report["foreign_keys_invalid_rows"].items():
        lines.append(f"- {key}: {count:,}")

    lines.append("\n5. TIME AND EVENT COUNTS")
    time_checks = report["time_checks"]
    lines.append(
        f"- Late events (> {time_checks['late_threshold_minutes']} minutes): "
        f"{time_checks['late_events_over_threshold']:,}"
    )
    lines.append(f"- ingest_time < event_time: {time_checks['ingest_before_event_rows']:,}")
    lines.append(f"- event_time < parcel.created_time: {time_checks['event_before_parcel_created_rows']:,}")
    buckets = report["tracking_event_count_per_parcel"]
    lines.append(
        "- Events per parcel: "
        f"0={buckets['zero_events']:,}; <5 (including 0)={buckets['under_5']:,}; 5-10={buckets['from_5_to_10']:,}; "
        f">10={buckets['over_10']:,}"
    )
    lines.append(f"- High-event detail: {buckets['high_event_detail_file']}")
    lines.append(f"- Late-event detail: {time_checks['late_events_detail_file']}")
    lines.append(f"- SLA detail: {report['sla']['detail_file']}")

    lines.append("\n6. TRANSITIONS")
    transitions = report["transitions"]
    if transitions["configured"]:
        lines.append(f"- Violations: {transitions['violation_count']:,}")
    else:
        lines.append("- NOT CHECKED: allowed_transitions chua duoc cau hinh.")

    lines.append("\n7. SLA")
    sla = report["sla"]
    lines.append(f"- Final DELIVERED: {sla['delivered_final_parcels']:,}")
    lines.append(f"- Evaluable: {sla['evaluable_delivered_parcels']:,}")
    lines.append(f"- Not evaluable: {sla['not_evaluable_missing_promised_or_delivery_time']:,}")
    lines.append(f"- Late: {sla['late_delivered_parcels']:,}")
    if sla["late_rate"] is None:
        lines.append("- Late rate: N/A")
    else:
        lines.append(f"- Late rate: {sla['late_rate']:.4%}")

    lines.append("\n8. DOMAIN REVIEW")
    for name, result in report["domains"].items():
        lines.append(
            f"- {name}: {result['interpretation']}; "
            f"observed={result['observed_values']}; "
            f"unrecognized={result['unrecognized_values']}"
        )

    lines.append("\n9. LIMITATIONS")
    for item in report["limitations"]:
        lines.append(f"- {item}")

    path.write_text("\n".join(lines) + "\n", encoding="utf-8")

