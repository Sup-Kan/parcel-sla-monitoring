from __future__ import annotations

import json
import sys
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_DIR = SCRIPT_DIR.parent.parent
DEFAULT_DATA_DIR = PROJECT_DIR / "data"
DEFAULT_OUTPUT_DIR = PROJECT_DIR / "audit_output"

# Quy mo generator: S/M/L tuong ung 10%/50%/100% tracking events muc tieu.
SCALE_TARGET_COUNTS = {
    "S": {"hub": 100, "parcel": 60_000, "tracking": 500_000},
    "M": {"hub": 100, "parcel": 300_000, "tracking": 2_500_000},
    "L": {"hub": 100, "parcel": 600_000, "tracking": 5_000_000},
}
# Tuong thich voi cac caller cu dang import TARGET_COUNTS (quy mo L).
TARGET_COUNTS = SCALE_TARGET_COUNTS["L"]

# Cot va kieu du lieu mong doi theo DATA_DICTIONARY.md.
REQUIRED_COLUMNS: dict[str, dict[str, str]] = {
    "hub": {
        "hub_id": "string",
        "region": "string",
        "capacity_per_hour": "integer",
    },
    "parcel": {
        "parcel_id": "string",
        "created_time": "timestamp_tz",
        "promised_time": "timestamp_tz",
        "origin_hub": "string",
        "dest_hub": "string",
        "service_type": "string",
        "weight_kg": "double",
    },
    "tracking": {
        "event_id": "string",
        "parcel_id": "string",
        "hub_id": "string",
        "event_time": "timestamp_tz",
        "ingest_time": "timestamp_tz",
        "status": "string",
    },
}

# Day la cac gia tri QUAN SAT trong DATA_DICTIONARY.md, chua duoc xem la
# danh muc nghiep vu day du. Chi config explicit moi bien chung thanh allowlist.
REFERENCE_DOMAINS = {
    "region": ["SOUTH", "CENTRAL", "HIGHLAND"],
    "service_type": ["STANDARD", "ECONOMY", "EXPRESS"],
    "status": [
        "CREATED",
        "PICKED",
        "IN_TRANSIT",
        "OUT_FOR_DELIVERY",
        "DELIVERED",
        "FAILED",
        "RETURNED",
    ],
}

EXAMPLE_CONFIG: dict[str, Any] = {
    "late_threshold_minutes": 5,
    "valid_regions": None,
    "valid_service_types": None,
    "valid_statuses": None,
    "min_capacity_per_hour": 1,
    "min_weight_kg": 0,
    "sla_hours_by_service": None,
    "sla_duration_tolerance_minutes": 0,
    "allowed_transitions": None,
}


def sql_literal(value: str | Path) -> str:
    """Quote mot string literal trong SQL DuckDB."""
    return "'" + str(value).replace("'", "''") + "'"



def json_safe(value: Any) -> Any:
    """Chuyen cac gia tri dac biet thanh kieu JSON co the serialize."""
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, (tuple, set)):
        return [json_safe(item) for item in value]
    if isinstance(value, list):
        return [json_safe(item) for item in value]
    if isinstance(value, dict):
        return {str(key): json_safe(item) for key, item in value.items()}
    if hasattr(value, "item"):
        try:
            return value.item()
        except (ValueError, TypeError):
            pass
    return value



def fetch_scalar(con: Any, sql: str, params: Iterable[Any] | None = None) -> Any:
    cursor = con.execute(sql, list(params or []))
    row = cursor.fetchone()
    return row[0] if row else None



def fetch_rows(con: Any, sql: str) -> list[dict[str, Any]]:
    cursor = con.execute(sql)
    names = [column[0] for column in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]



def copy_csv(con: Any, query: str, destination: Path) -> None:
    """Ghi ket qua truy van ra CSV ma khong can nap toan bo vao Python."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    con.execute(
        f"COPY ({query}) TO {sql_literal(destination)} "
        "(HEADER, DELIMITER ',', QUOTE '\"', ESCAPE '\"')"
    )



def load_config(config_path: Path | None) -> dict[str, Any]:
    config = dict(EXAMPLE_CONFIG)
    if config_path is None:
        return config

    with config_path.open("r", encoding="utf-8") as file:
        user_config = json.load(file)
    if not isinstance(user_config, dict):
        raise ValueError("File config phai la mot JSON object.")
    unknown = sorted(set(user_config) - set(EXAMPLE_CONFIG))
    if unknown:
        raise ValueError(f"Config co khoa khong duoc ho tro: {', '.join(unknown)}")
    config.update(user_config)
    return config



def validate_config(config: dict[str, Any]) -> None:
    threshold = config.get("late_threshold_minutes")
    if not isinstance(threshold, (int, float)) or threshold < 0:
        raise ValueError("late_threshold_minutes phai la so >= 0.")

    for key in ("valid_regions", "valid_service_types", "valid_statuses"):
        value = config.get(key)
        if value is not None and (
            not isinstance(value, list)
            or any(not isinstance(item, str) for item in value)
        ):
            raise ValueError(f"{key} phai la danh sach chuoi hoac null.")

    for key in ("min_capacity_per_hour", "min_weight_kg", "sla_duration_tolerance_minutes"):
        value = config.get(key)
        if not isinstance(value, (int, float)) or value < 0:
            raise ValueError(f"{key} phai la so >= 0.")

    sla_map = config.get("sla_hours_by_service")
    if sla_map is not None:
        if not isinstance(sla_map, dict) or not sla_map or any(
            not isinstance(k, str)
            or not isinstance(v, (int, float))
            or v <= 0
            for k, v in sla_map.items()
        ):
            raise ValueError("sla_hours_by_service phai la object {service_type: so_gio_duong} hoac null.")

    transitions = config.get("allowed_transitions")
    if transitions is not None:
        if not isinstance(transitions, dict) or not transitions:
            raise ValueError("allowed_transitions phai la object khong rong {from_status: [to_status, ...]} hoac null.")
        for source, targets in transitions.items():
            if not isinstance(source, str) or not isinstance(targets, list) or any(
                not isinstance(target, str) for target in targets
            ):
                raise ValueError("Moi muc allowed_transitions phai co dang 'STATUS': ['STATUS', ...].")



def write_json(path: Path, payload: dict[str, Any]) -> None:
    with path.open("w", encoding="utf-8") as file:
        json.dump(json_safe(payload), file, ensure_ascii=False, indent=2, default=str)

