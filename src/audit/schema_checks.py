from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from typing import Any

from .common import (
    REQUIRED_COLUMNS, SCALE_TARGET_COUNTS, TARGET_COUNTS, REFERENCE_DOMAINS,
    copy_csv, fetch_scalar, sql_literal, write_json,
)

def type_matches(actual_type: str, expected_kind: str) -> bool:
    actual = actual_type.upper().replace(" ", " ")
    if expected_kind == "string":
        return any(token in actual for token in ("VARCHAR", "STRING", "TEXT", "CHAR"))
    if expected_kind == "integer":
        return any(token in actual for token in ("TINYINT", "SMALLINT", "INTEGER", "BIGINT", "INT"))
    if expected_kind == "double":
        return any(token in actual for token in ("DOUBLE", "FLOAT", "DECIMAL"))
    if expected_kind == "timestamp_tz":
        return "TIMESTAMP" in actual and (
            "WITH TIME ZONE" in actual or "TIMESTAMPTZ" in actual
        )
    return False



def inspect_schema(con: Any, table: str, path: Path) -> dict[str, Any]:
    description = con.execute(
        f"DESCRIBE SELECT * FROM read_parquet({sql_literal(path)})"
    ).fetchall()
    actual_types = {row[0]: row[1] for row in description}

    checks = []
    missing = []
    mismatched = []
    for column, expected in REQUIRED_COLUMNS[table].items():
        actual = actual_types.get(column)
        if actual is None:
            missing.append(column)
            checks.append({
                "column": column,
                "expected": expected,
                "actual": None,
                "ok": False,
            })
        else:
            ok = type_matches(actual, expected)
            if not ok:
                mismatched.append({"column": column, "expected": expected, "actual": actual})
            checks.append({
                "column": column,
                "expected": expected,
                "actual": actual,
                "ok": ok,
            })

    return {
        "file": str(path),
        "checks": checks,
        "missing_columns": missing,
        "type_mismatches": mismatched,
        "ok": not missing and not mismatched,
    }



def validate_required_files(data_dir: Path) -> dict[str, Path]:
    paths = {name: data_dir / f"{name}.parquet" for name in REQUIRED_COLUMNS}
    missing_files = [str(path) for path in paths.values() if not path.is_file()]
    if missing_files:
        raise FileNotFoundError(
            "Khong tim thay cac Parquet sau: " + ", ".join(missing_files)
        )
    return paths



def create_views(con: Any, paths: dict[str, Path]) -> None:
    for table, path in paths.items():
        columns = ", ".join(f'"{c}"' for c in REQUIRED_COLUMNS[table])
        con.execute(
            f"CREATE OR REPLACE TEMP VIEW {table} AS "
            f"SELECT {columns} FROM read_parquet({sql_literal(path)})"
        )



def table_count(con: Any, table: str) -> int:
    return int(fetch_scalar(con, f"SELECT COUNT(*) FROM {table}") or 0)


def identify_scale(data_dir: Path, counts: dict[str, int]) -> str:
    """Read the generator scale from its manifest, or infer exact standard counts."""
    manifest_path = data_dir / "generation_manifest.json"
    if manifest_path.is_file():
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            scale = str(manifest.get("scale", "")).upper()
            if scale in SCALE_TARGET_COUNTS:
                return scale
        except (OSError, json.JSONDecodeError):
            pass
    for scale, target in SCALE_TARGET_COUNTS.items():
        if counts == target:
            return scale
    return "CUSTOM"


def compare_counts(counts: dict[str, int], targets: dict[str, int]) -> dict[str, dict[str, Any]]:
    return {
        table: {
            "target": targets[table],
            "actual": counts[table],
            "delta": counts[table] - targets[table],
            "status": (
                "MATCH" if counts[table] == targets[table]
                else "BELOW_TARGET" if counts[table] < targets[table]
                else "ABOVE_TARGET"
            ),
        }
        for table in counts
    }



def duplicate_metrics(con: Any, table: str, key: str) -> dict[str, int]:
    row = con.execute(
        f"""SELECT
                COUNT(*) AS duplicate_groups,
                COALESCE(SUM(n - 1), 0) AS excess_rows
            FROM (
                SELECT COUNT(*) AS n
                FROM {table}
                WHERE {key} IS NOT NULL
                GROUP BY {key}
                HAVING COUNT(*) > 1
            ) d"""
    ).fetchone()
    return {
        "duplicate_groups": int(row[0] or 0),
        "excess_rows": int(row[1] or 0),
    }



def domain_audit(
    con: Any,
    config: dict[str, Any],
    table: str,
    column: str,
    config_key: str,
    reference_values: list[str] | None,
) -> dict[str, Any]:
    observed = [
        row[0]
        for row in con.execute(
            f"SELECT DISTINCT {column} FROM {table} "
            f"WHERE {column} IS NOT NULL ORDER BY {column}"
        ).fetchall()
    ]
    configured = config.get(config_key)
    enforced_values = configured if configured is not None else None
    compare_values = enforced_values if enforced_values is not None else reference_values

    unknown_values = []
    if compare_values is not None:
        compare_set = set(compare_values)
        unknown_values = [value for value in observed if value not in compare_set]

    reference_unrecognized_rows = None
    if compare_values is not None:
        if compare_values:
            compare_sql = ", ".join(sql_literal(value) for value in compare_values)
            reference_unrecognized_rows = int(fetch_scalar(
                con,
                f"SELECT COUNT(*) FROM {table} WHERE {column} IS NOT NULL "
                f"AND {column} NOT IN ({compare_sql})",
            ) or 0)
        else:
            reference_unrecognized_rows = int(fetch_scalar(
                con,
                f"SELECT COUNT(*) FROM {table} WHERE {column} IS NOT NULL",
            ) or 0)

    invalid_rows = None
    if enforced_values is not None:
        if enforced_values:
            values_sql = ", ".join(sql_literal(value) for value in enforced_values)
            invalid_rows = int(fetch_scalar(
                con,
                f"SELECT COUNT(*) FROM {table} WHERE {column} IS NOT NULL "
                f"AND {column} NOT IN ({values_sql})",
            ) or 0)
        else:
            invalid_rows = int(fetch_scalar(
                con,
                f"SELECT COUNT(*) FROM {table} WHERE {column} IS NOT NULL",
            ) or 0)

    return {
        "table": table,
        "column": column,
        "observed_values": observed,
        "dictionary_reference_values": reference_values,
        "comparison_values": compare_values,
        "unrecognized_values": unknown_values,
        "reference_unrecognized_rows_count": reference_unrecognized_rows,
        "configured_allowlist": enforced_values is not None,
        "invalid_rows_count": invalid_rows,
        "interpretation": (
            "ENFORCED_CONFIG" if enforced_values is not None
            else "PROVISIONAL_REFERENCE_ONLY" if reference_values is not None
            else "OBSERVE_ONLY_NO_DOMAIN_CONFIGURED"
        ),
    }



def run_schema_checks(
    con: Any,
    data_dir: Path,
    paths: dict[str, Path],
    config: dict[str, Any],
    output_dir: Path,
) -> dict[str, Any]:
    # Kiem tra schema truoc khi chay cac phep join/aggregate.
    schema = {
        table: inspect_schema(con, table, path)
        for table, path in paths.items()
    }
    schema_errors = [
        f"{table}: missing={info['missing_columns']}, type_mismatches={info['type_mismatches']}"
        for table, info in schema.items()
        if not info["ok"]
    ]
    if schema_errors:
        partial = {
            "generated_at": datetime.now().astimezone().isoformat(),
            "data_dir": str(data_dir),
            "schema": schema,
            "fatal_errors": schema_errors,
        }
        write_json(output_dir / "audit_report.json", partial)
        raise ValueError(
            "Schema khong khop DATA_DICTIONARY.md; da ghi ket qua schema vao "
            f"{output_dir / 'audit_report.json'}. Chi tiet: " + "; ".join(schema_errors)
        )

    create_views(con, paths)
    counts = {table: table_count(con, table) for table in REQUIRED_COLUMNS}

    scale_name = identify_scale(data_dir, counts)
    scale_targets = SCALE_TARGET_COUNTS.get(scale_name, TARGET_COUNTS)
    scale = compare_counts(counts, scale_targets)
    scale_l = compare_counts(counts, TARGET_COUNTS)

    # Null checks cho tat ca cot bat buoc.
    nulls: dict[str, Any] = {}
    for table, columns in REQUIRED_COLUMNS.items():
        total = counts[table]
        nulls[table] = {}
        for column in columns:
            null_count = int(fetch_scalar(
                con,
                f"SELECT COUNT(*) FROM {table} WHERE {column} IS NULL",
            ) or 0)
            nulls[table][column] = {
                "null_count": null_count,
                "null_rate": (null_count / total) if total else None,
            }

    # Duplicate khoa chinh va hai dinh nghia duplicate tracking.
    duplicates = {
        "hub.hub_id": duplicate_metrics(con, "hub", "hub_id"),
        "parcel.parcel_id": duplicate_metrics(con, "parcel", "parcel_id"),
        "tracking.event_id": duplicate_metrics(con, "tracking", "event_id"),
    }
    natural_key_sql = "parcel_id, hub_id, event_time, status"
    natural_key = con.execute(
        f"""SELECT COUNT(*), COALESCE(SUM(n - 1), 0)
            FROM (
                SELECT COUNT(*) AS n
                FROM tracking
                WHERE parcel_id IS NOT NULL AND hub_id IS NOT NULL
                  AND event_time IS NOT NULL AND status IS NOT NULL
                GROUP BY {natural_key_sql}
                HAVING COUNT(*) > 1
            ) d"""
    ).fetchone()
    duplicates["tracking.natural_key"] = {
        "definition": "parcel_id + hub_id + event_time + status (bo qua dong co NULL o mot trong bon cot)",
        "duplicate_groups": int(natural_key[0] or 0),
        "excess_rows": int(natural_key[1] or 0),
        "note": "So lieu nay co the chong lap voi duplicate event_id; khong cong hai chi so voi nhau.",
    }
    duplicate_denominators = {
        "hub_id_non_null_rows": int(fetch_scalar(con, "SELECT COUNT(*) FROM hub WHERE hub_id IS NOT NULL") or 0),
        "parcel_id_non_null_rows": int(fetch_scalar(con, "SELECT COUNT(*) FROM parcel WHERE parcel_id IS NOT NULL") or 0),
        "event_id_non_null_rows": int(fetch_scalar(con, "SELECT COUNT(*) FROM tracking WHERE event_id IS NOT NULL") or 0),
        "natural_key_eligible_rows": int(fetch_scalar(
            con,
            """SELECT COUNT(*) FROM tracking
               WHERE parcel_id IS NOT NULL AND hub_id IS NOT NULL
                 AND event_time IS NOT NULL AND status IS NOT NULL""",
        ) or 0),
    }

    # Xuat day du cac dong thuoc nhom duplicate de dieu tra.
    copy_csv(
        con,
        """WITH dup AS (
               SELECT event_id FROM tracking
               WHERE event_id IS NOT NULL
               GROUP BY event_id HAVING COUNT(*) > 1
           )
           SELECT t.* FROM tracking t JOIN dup d USING (event_id)
           ORDER BY t.event_id, t.parcel_id, t.event_time""",
        output_dir / "duplicate_event_id_rows.csv",
    )
    copy_csv(
        con,
        """WITH dup AS (
               SELECT parcel_id, hub_id, event_time, status
               FROM tracking
               WHERE parcel_id IS NOT NULL AND hub_id IS NOT NULL
                 AND event_time IS NOT NULL AND status IS NOT NULL
               GROUP BY parcel_id, hub_id, event_time, status
               HAVING COUNT(*) > 1
           )
           SELECT t.* FROM tracking t JOIN dup d
             ON t.parcel_id = d.parcel_id
            AND t.hub_id = d.hub_id
            AND t.event_time = d.event_time
            AND t.status = d.status
           ORDER BY t.parcel_id, t.event_time, t.event_id""",
        output_dir / "duplicate_natural_key_rows.csv",
    )

    # Khoa ngoai sai. NULL duoc thong ke rieng trong phan nulls.
    foreign_keys = {
        "parcel.origin_hub -> hub.hub_id": int(fetch_scalar(
            con,
            """SELECT COUNT(*) FROM parcel p
               WHERE p.origin_hub IS NOT NULL
                 AND NOT EXISTS (SELECT 1 FROM hub h WHERE h.hub_id = p.origin_hub)""",
        ) or 0),
        "parcel.dest_hub -> hub.hub_id": int(fetch_scalar(
            con,
            """SELECT COUNT(*) FROM parcel p
               WHERE p.dest_hub IS NOT NULL
                 AND NOT EXISTS (SELECT 1 FROM hub h WHERE h.hub_id = p.dest_hub)""",
        ) or 0),
        "tracking.parcel_id -> parcel.parcel_id": int(fetch_scalar(
            con,
            """SELECT COUNT(*) FROM tracking t
               WHERE t.parcel_id IS NOT NULL
                 AND NOT EXISTS (SELECT 1 FROM parcel p WHERE p.parcel_id = t.parcel_id)""",
        ) or 0),
        "tracking.hub_id -> hub.hub_id": int(fetch_scalar(
            con,
            """SELECT COUNT(*) FROM tracking t
               WHERE t.hub_id IS NOT NULL
                 AND NOT EXISTS (SELECT 1 FROM hub h WHERE h.hub_id = t.hub_id)""",
        ) or 0),
    }

    foreign_key_denominators = {
        "parcel.origin_hub -> hub.hub_id": int(fetch_scalar(con, "SELECT COUNT(*) FROM parcel WHERE origin_hub IS NOT NULL") or 0),
        "parcel.dest_hub -> hub.hub_id": int(fetch_scalar(con, "SELECT COUNT(*) FROM parcel WHERE dest_hub IS NOT NULL") or 0),
        "tracking.parcel_id -> parcel.parcel_id": int(fetch_scalar(con, "SELECT COUNT(*) FROM tracking WHERE parcel_id IS NOT NULL") or 0),
        "tracking.hub_id -> hub.hub_id": int(fetch_scalar(con, "SELECT COUNT(*) FROM tracking WHERE hub_id IS NOT NULL") or 0),
    }

    # Domain: gia tri quan sat tu tu dien va allowlist neu duoc cau hinh.
    domains = {
        "hub.region": domain_audit(
            con, config, "hub", "region", "valid_regions", REFERENCE_DOMAINS["region"]
        ),
        "parcel.service_type": domain_audit(
            con, config, "parcel", "service_type", "valid_service_types", REFERENCE_DOMAINS["service_type"]
        ),
        "tracking.status": domain_audit(
            con, config, "tracking", "status", "valid_statuses", REFERENCE_DOMAINS["status"]
        ),
    }

    min_capacity = config.get("min_capacity_per_hour", 1)
    min_weight = config.get("min_weight_kg", 0)
    value_ranges = {
        "hub.capacity_per_hour_below_min": {
            "minimum": min_capacity,
            "invalid_rows": int(fetch_scalar(
                con,
                f"SELECT COUNT(*) FROM hub WHERE capacity_per_hour < {float(min_capacity)}",
            ) or 0),
            "assumption": "Mac dinh capacity_per_hour phai >= 1; co the doi trong config.",
        },
        "parcel.weight_kg_below_min": {
            "minimum": min_weight,
            "invalid_rows": int(fetch_scalar(
                con,
                f"SELECT COUNT(*) FROM parcel WHERE weight_kg < {float(min_weight)}",
            ) or 0),
            "assumption": "Mac dinh weight_kg phai >= 0; khong dat gioi han tren khi chua co dac ta.",
        },
        "parcel.promised_before_created": {
            "invalid_rows": int(fetch_scalar(
                con,
                """SELECT COUNT(*) FROM parcel
                   WHERE created_time IS NOT NULL AND promised_time IS NOT NULL
                     AND promised_time < created_time""",
            ) or 0),
        },
    }

    
    return {
        "schema": schema,
        "counts": counts,
        "scale": scale,
        "scale_name": scale_name,
        "scale_L": scale_l,
        "nulls": nulls,
        "duplicates": duplicates,
        "duplicate_denominators": duplicate_denominators,
        "foreign_keys": foreign_keys,
        "foreign_key_denominators": foreign_key_denominators,
        "domains": domains,
        "value_ranges": value_ranges,
    }
