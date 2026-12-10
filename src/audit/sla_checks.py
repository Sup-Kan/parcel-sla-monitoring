from __future__ import annotations

from pathlib import Path
from typing import Any

from .common import copy_csv, fetch_scalar, fetch_rows


def run_sla_checks(
    con: Any,
    config: dict[str, Any],
    output_dir: Path,
    duplicates: dict[str, Any],
    duplicate_denominators: dict[str, int],
    foreign_keys: dict[str, int],
    foreign_key_denominators: dict[str, int],
    nulls: dict[str, Any],
    counts: dict[str, int],
    domains: dict[str, Any],
    transition_result: dict[str, Any],
    late_events: int,
    time_comparable_events: int,
) -> dict[str, Any]:
    # Chi dung parcel_id khong NULL va khong trung de tinh SLA.
    # Neu ID parcel trung, khong the xac dinh duy nhat promised_time/service_type.
    con.execute("""CREATE OR REPLACE TEMP VIEW unique_parcel_records AS
        SELECT p.*
        FROM parcel p
        INNER JOIN (
            SELECT parcel_id
            FROM parcel
            WHERE parcel_id IS NOT NULL
            GROUP BY parcel_id
            HAVING COUNT(*) = 1
        ) u USING (parcel_id)""")

    duplicate_parcel_rows = int(fetch_scalar(
        con,
        """SELECT COUNT(*) FROM parcel p
           WHERE p.parcel_id IS NOT NULL
             AND p.parcel_id IN (
                 SELECT parcel_id FROM parcel
                 WHERE parcel_id IS NOT NULL
                 GROUP BY parcel_id HAVING COUNT(*) > 1
             )""",
    ) or 0)

    # Trang thai cuoi va SLA. Chon event cuoi theo cung thu tu event_time/event_id.
    con.execute("""CREATE OR REPLACE TEMP VIEW final_tracking_state AS
        SELECT parcel_id, event_id AS final_event_id,
               event_time AS final_event_time, status AS final_status
        FROM tracking
        WHERE parcel_id IS NOT NULL AND event_time IS NOT NULL
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY parcel_id
            ORDER BY event_time DESC NULLS FIRST, event_id DESC NULLS FIRST
        ) = 1""")
    con.execute("""CREATE OR REPLACE TEMP VIEW delivered_sla AS
        SELECT
            p.parcel_id, p.service_type, p.promised_time,
            f.final_event_time AS delivered_time,
            f.final_event_id,
            CASE WHEN p.promised_time IS NOT NULL AND f.final_event_time IS NOT NULL
                 THEN TRUE ELSE FALSE END AS evaluable,
            CASE WHEN p.promised_time IS NOT NULL AND f.final_event_time IS NOT NULL
                       AND f.final_event_time > p.promised_time
                 THEN TRUE ELSE FALSE END AS is_late
        FROM unique_parcel_records p
        JOIN final_tracking_state f ON f.parcel_id = p.parcel_id
        WHERE f.final_status = 'DELIVERED'""")
    copy_csv(
        con,
        """SELECT * FROM delivered_sla ORDER BY parcel_id""",
        output_dir / "delivered_sla_detail.csv",
    )
    sla_counts = con.execute(
        """SELECT
            COUNT(*) AS delivered_final,
            COUNT(*) FILTER (WHERE evaluable) AS evaluable_delivered,
            COUNT(*) FILTER (WHERE NOT evaluable) AS not_evaluable_delivered,
            COUNT(*) FILTER (WHERE evaluable AND is_late) AS late_delivered,
            COUNT(*) FILTER (WHERE evaluable AND NOT is_late) AS on_time_delivered
           FROM delivered_sla"""
    ).fetchone()
    delivered_final, evaluable_delivered, not_evaluable, late_delivered, on_time = [
        int(value or 0) for value in sla_counts
    ]
    sla = {
        "definition": "Chi tinh parcel co final_status = DELIVERED; delivered_time la event_time cua tracking event cuoi cung co event_time khong NULL. Dong tracking thieu event_time khong duoc dung de suy ra thu tu/trang thai cuoi.",
        "delivered_final_parcels": delivered_final,
        "evaluable_delivered_parcels": evaluable_delivered,
        "not_evaluable_missing_promised_or_delivery_time": not_evaluable,
        "late_delivered_parcels": late_delivered,
        "on_time_delivered_parcels": on_time,
        "late_rate": (late_delivered / evaluable_delivered) if evaluable_delivered else None,
        "late_rate_denominator": "evaluable_delivered_parcels (co du promised_time va delivered_time)",
        "excluded_duplicate_parcel_id_groups": duplicates["parcel.parcel_id"]["duplicate_groups"],
        "excluded_duplicate_parcel_rows": duplicate_parcel_rows,
        "excluded_null_parcel_id_rows": nulls["parcel"]["parcel_id"]["null_count"],
    }

    def rate(numerator: int | None, denominator: int | None) -> float | None:
        if numerator is None or denominator in (None, 0):
            return None
        return numerator / denominator

    transition_rate = rate(
        transition_result["violation_count"],
        transition_result["adjacent_pairs_count"],
    )
    observed_rates = {
        "late_tracking_events": {
            "numerator": late_events,
            "denominator": time_comparable_events,
            "rate": rate(late_events, time_comparable_events),
        },
        "duplicate_event_id_excess_rows": {
            "numerator": duplicates["tracking.event_id"]["excess_rows"],
            "denominator": duplicate_denominators["event_id_non_null_rows"],
            "rate": rate(duplicates["tracking.event_id"]["excess_rows"], duplicate_denominators["event_id_non_null_rows"]),
        },
        "duplicate_natural_key_excess_rows": {
            "numerator": duplicates["tracking.natural_key"]["excess_rows"],
            "denominator": duplicate_denominators["natural_key_eligible_rows"],
            "rate": rate(duplicates["tracking.natural_key"]["excess_rows"], duplicate_denominators["natural_key_eligible_rows"]),
        },
        "invalid_foreign_keys": {
            key: {
                "numerator": foreign_keys[key],
                "denominator": foreign_key_denominators[key],
                "rate": rate(foreign_keys[key], foreign_key_denominators[key]),
            }
            for key in foreign_keys
        },
        "unrecognized_status_vs_reference": {
            "numerator": domains["tracking.status"]["reference_unrecognized_rows_count"],
            "denominator": counts["tracking"] - nulls["tracking"]["status"]["null_count"],
            "rate": rate(
                domains["tracking.status"]["reference_unrecognized_rows_count"],
                counts["tracking"] - nulls["tracking"]["status"]["null_count"],
            ),
            "note": "So voi gia tri quan sat trong DATA_DICTIONARY; chua phai allowlist neu config chua khai bao.",
        },
        "invalid_transitions": {
            "numerator": transition_result["violation_count"],
            "denominator": transition_result["adjacent_pairs_count"],
            "rate": transition_rate,
            "note": "Chi co gia tri khi allowed_transitions duoc cau hinh.",
        },
        "late_delivered_sla": {
            "numerator": late_delivered,
            "denominator": evaluable_delivered,
            "rate": sla["late_rate"],
        },
    }

    # Kiem tra promised_time co phu hop SLA gio theo service_type neu co mapping.
    sla_mapping = config.get("sla_hours_by_service")
    sla_consistency: dict[str, Any] = {
        "configured": sla_mapping is not None,
        "mapping_hours": sla_mapping,
        "mismatch_rows": None,
        "unmapped_service_types": None,
        "unmapped_parcel_rows": None,
        "note": "Khong kiem tra promised_time = created_time + SLA hours neu chua co mapping.",
    }
    if sla_mapping is not None:
        con.execute("CREATE OR REPLACE TEMP TABLE service_sla (service_type VARCHAR, sla_hours DOUBLE)")
        if sla_mapping:
            con.executemany(
                "INSERT INTO service_sla VALUES (?, ?)",
                list(sla_mapping.items()),
            )
        sla_consistency["unmapped_service_types"] = [
            row[0]
            for row in con.execute(
                """SELECT DISTINCT p.service_type FROM parcel p
                   WHERE p.service_type IS NOT NULL
                     AND NOT EXISTS (SELECT 1 FROM service_sla s WHERE s.service_type = p.service_type)
                   ORDER BY p.service_type"""
            ).fetchall()
        ]
        sla_consistency["unmapped_parcel_rows"] = int(fetch_scalar(
            con,
            """SELECT COUNT(*) FROM unique_parcel_records p
               WHERE p.service_type IS NOT NULL
                 AND NOT EXISTS (SELECT 1 FROM service_sla s WHERE s.service_type = p.service_type)""",
        ) or 0)
        tolerance_minutes = float(config.get("sla_duration_tolerance_minutes", 0))
        sla_consistency["mismatch_rows"] = int(fetch_scalar(
            con,
            f"""SELECT COUNT(*)
                FROM unique_parcel_records p JOIN service_sla s USING (service_type)
                WHERE p.created_time IS NOT NULL AND p.promised_time IS NOT NULL
                  AND ABS(date_diff(
                        'microsecond',
                        p.promised_time,
                        p.created_time + s.sla_hours * INTERVAL '1 hour'
                      )) > {tolerance_minutes} * 60000000""",
        ) or 0)
        sla_consistency["note"] = "So sanh promised_time voi created_time + SLA gio trong config, co tolerance."

    
    return {
        "sla": sla,
        "sla_consistency": sla_consistency,
        "observed_rates": observed_rates,
    }
