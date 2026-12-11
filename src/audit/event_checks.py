from __future__ import annotations

from pathlib import Path
from typing import Any

from .common import copy_csv, fetch_rows, fetch_scalar


def run_event_checks(
    con: Any,
    config: dict[str, Any],
    output_dir: Path,
) -> dict[str, Any]:
    # Thoi gian event va ingest: nguong mac dinh 5 phut, tuy chinh trong config.
    late_threshold = float(config["late_threshold_minutes"])
    time_comparable_events = int(fetch_scalar(
        con,
        """SELECT COUNT(*) FROM tracking
           WHERE event_time IS NOT NULL AND ingest_time IS NOT NULL""",
    ) or 0)
    late_events = int(fetch_scalar(
        con,
        f"""SELECT COUNT(*) FROM tracking
            WHERE event_time IS NOT NULL AND ingest_time IS NOT NULL
              AND date_diff('microsecond', event_time, ingest_time) > {late_threshold} * 60000000""",
    ) or 0)
    ingest_before_event = int(fetch_scalar(
        con,
        """SELECT COUNT(*) FROM tracking
           WHERE event_time IS NOT NULL AND ingest_time IS NOT NULL
             AND ingest_time < event_time""",
    ) or 0)
    event_before_created = int(fetch_scalar(
        con,
        """SELECT COUNT(*) FROM tracking t
           JOIN (
               SELECT parcel_id, MIN(created_time) AS created_time
               FROM parcel
               WHERE parcel_id IS NOT NULL
               GROUP BY parcel_id
               HAVING COUNT(*) = 1
           ) p ON p.parcel_id = t.parcel_id
           WHERE t.event_time IS NOT NULL AND p.created_time IS NOT NULL
             AND t.event_time < p.created_time""",
    ) or 0)
    copy_csv(
        con,
        f"""SELECT *,
                   date_diff('microsecond', event_time, ingest_time) / 60000000.0 AS delay_minutes
            FROM tracking
            WHERE event_time IS NOT NULL AND ingest_time IS NOT NULL
              AND date_diff('microsecond', event_time, ingest_time) > {late_threshold} * 60000000
            ORDER BY event_time, event_id""",
        output_dir / "late_tracking_events.csv",
    )

    # Dem event theo parcel_id duy nhat, tranh nhan so event neu parcel.parcel_id bi trung.
    # Parcel co parcel_id NULL khong the lien ket voi tracking va duoc thong ke rieng.
    con.execute("""CREATE OR REPLACE TEMP VIEW parcel_event_counts AS
        WITH parcel_keys AS (
            SELECT parcel_id
            FROM parcel
            WHERE parcel_id IS NOT NULL
            GROUP BY parcel_id
        ),
        tracking_counts AS (
            SELECT parcel_id, COUNT(*) AS event_count
            FROM tracking
            WHERE parcel_id IS NOT NULL
            GROUP BY parcel_id
        )
        SELECT p.parcel_id, COALESCE(t.event_count, 0) AS event_count
        FROM parcel_keys p
        LEFT JOIN tracking_counts t USING (parcel_id)""")
    event_count_distribution = con.execute(
        """SELECT
            COUNT(*) FILTER (WHERE event_count = 0) AS zero_events,
            COUNT(*) FILTER (WHERE event_count < 5) AS under_5,
            COUNT(*) FILTER (WHERE event_count BETWEEN 5 AND 10) AS from_5_to_10,
            COUNT(*) FILTER (WHERE event_count > 10) AS over_10,
            COUNT(*) AS parcels_total
           FROM parcel_event_counts"""
    ).fetchone()
    high_event_parcel_count = int(fetch_scalar(
        con, "SELECT COUNT(*) FROM parcel_event_counts WHERE event_count > 10"
    ) or 0)
    con.execute("""CREATE OR REPLACE TEMP VIEW high_event_parcel_stats AS
        SELECT
            parcel_id,
            COUNT(*) FILTER (WHERE status = 'IN_TRANSIT') AS in_transit_event_count,
            COUNT(DISTINCT hub_id) FILTER (WHERE status = 'IN_TRANSIT') AS in_transit_distinct_hubs
        FROM tracking
        GROUP BY parcel_id""")
    copy_csv(
        con,
        """SELECT
               t.event_id, t.parcel_id, c.event_count,
               t.hub_id, t.event_time, t.ingest_time, t.status,
               COALESCE(s.in_transit_event_count, 0) AS in_transit_event_count,
               COALESCE(s.in_transit_distinct_hubs, 0) AS in_transit_distinct_hubs,
               CASE WHEN COALESCE(s.in_transit_distinct_hubs, 0) > 1
                    THEN TRUE ELSE FALSE END AS in_transit_at_multiple_hubs
           FROM tracking t
           JOIN parcel_event_counts c ON c.parcel_id = t.parcel_id
           LEFT JOIN high_event_parcel_stats s ON s.parcel_id = t.parcel_id
           WHERE c.event_count > 10
           ORDER BY t.parcel_id, t.event_time, t.event_id""",
        output_dir / "high_event_parcels_events.csv",
    )

    # F01: de-duplicate tracking rows by the configured natural key before
    # building status sequences. Keep rows with incomplete natural keys as-is.
    con.execute("""CREATE OR REPLACE TEMP VIEW tracking_transition_input AS
        WITH ranked AS (
            SELECT *,
                CASE
                    WHEN parcel_id IS NOT NULL AND hub_id IS NOT NULL
                     AND event_time IS NOT NULL AND status IS NOT NULL
                    THEN ROW_NUMBER() OVER (
                        PARTITION BY parcel_id, hub_id, event_time, status
                        ORDER BY event_id ASC NULLS LAST
                    )
                    ELSE 1
                END AS natural_key_rank
            FROM tracking
            WHERE parcel_id IS NOT NULL AND event_time IS NOT NULL
        )
        SELECT * EXCLUDE (natural_key_rank)
        FROM ranked
        WHERE natural_key_rank = 1""")
    transition_rows_before_dedup = int(fetch_scalar(
        con,
        "SELECT COUNT(*) FROM tracking WHERE parcel_id IS NOT NULL AND event_time IS NOT NULL",
    ) or 0)
    transition_rows_after_dedup = int(fetch_scalar(
        con, "SELECT COUNT(*) FROM tracking_transition_input"
    ) or 0)

    # Ordering follows F01: event_time ascending, event_id tie-break.
    con.execute("""CREATE OR REPLACE TEMP VIEW tracking_transitions AS
        SELECT
            parcel_id, event_id, event_time, status,
            LAG(event_id) OVER (
                PARTITION BY parcel_id
                ORDER BY event_time ASC NULLS LAST, event_id ASC NULLS LAST
            ) AS previous_event_id,
            LAG(status) OVER (
                PARTITION BY parcel_id
                ORDER BY event_time ASC NULLS LAST, event_id ASC NULLS LAST
            ) AS previous_status
        FROM tracking_transition_input""")
    copy_csv(
        con,
        """SELECT previous_status, status AS next_status, COUNT(*) AS pair_count
           FROM tracking_transitions
           WHERE previous_status IS NOT NULL AND status IS NOT NULL
           GROUP BY previous_status, status
           ORDER BY pair_count DESC, previous_status, next_status""",
        output_dir / "observed_status_transitions.csv",
    )
    transition_configured = config.get("allowed_transitions") is not None
    transition_result: dict[str, Any] = {
        "configured": transition_configured,
        "ordering": "Natural-key duplicates removed first; event_time ASC, event_id ASC; NULLS LAST",
        "duplicate_rows_removed_before_transitions": transition_rows_before_dedup - transition_rows_after_dedup,
        "transition_input_rows_after_dedup": transition_rows_after_dedup,
        "violation_count": None,
        "allowed_transitions": config.get("allowed_transitions"),
        "note": (
            "Chua co allowed_transitions; chi tao du lieu chuoi de audit, khong ket luan transition sai."
            if not transition_configured else "Kiem tra cac cap trang thai lien tiep theo allowlist trong config."
        ),
    }
    if transition_configured:
        allowed_pairs = [
            (source, target)
            for source, targets in config["allowed_transitions"].items()
            for target in targets
        ]
        con.execute("CREATE OR REPLACE TEMP TABLE allowed_transitions (from_status VARCHAR, to_status VARCHAR)")
        if allowed_pairs:
            con.executemany(
                "INSERT INTO allowed_transitions VALUES (?, ?)",
                allowed_pairs,
            )
        con.execute("""CREATE OR REPLACE TEMP VIEW transition_violations AS
            SELECT t.*
            FROM tracking_transitions t
            WHERE t.previous_status IS NOT NULL AND t.status IS NOT NULL
              AND NOT EXISTS (
                  SELECT 1 FROM allowed_transitions a
                  WHERE a.from_status = t.previous_status
                    AND a.to_status = t.status
              )""")
        transition_result["violation_count"] = int(fetch_scalar(
            con, "SELECT COUNT(*) FROM transition_violations"
        ) or 0)
        copy_csv(
            con,
            "SELECT * FROM transition_violations ORDER BY parcel_id, event_time, event_id",
            output_dir / "transition_violations.csv",
        )
        transition_result["adjacent_pairs_count"] = int(fetch_scalar(
            con,
            """SELECT COUNT(*) FROM tracking_transitions
               WHERE previous_status IS NOT NULL AND status IS NOT NULL""",
        ) or 0)
    else:
        transition_result["adjacent_pairs_count"] = int(fetch_scalar(
            con,
            """SELECT COUNT(*) FROM tracking_transitions
               WHERE previous_status IS NOT NULL AND status IS NOT NULL""",
        ) or 0)

    
    return {
        "late_threshold": late_threshold,
        "late_events": late_events,
        "time_comparable_events": time_comparable_events,
        "ingest_before_event": ingest_before_event,
        "event_before_created": event_before_created,
        "event_count_distribution": event_count_distribution,
        "high_event_parcel_count": high_event_parcel_count,
        "transition_result": transition_result,
        "transition_configured": transition_configured,
    }


def run_distribution_checks(
    con: Any,
    event_count_distribution: tuple[Any, ...],
    high_event_parcel_count: int,
    counts: dict[str, int],
    nulls: dict[str, Any],
    output_dir: Path,
) -> dict[str, Any]:
    # Phan bo service va trang thai cuoi.
    service_distribution = fetch_rows(
        con,
        """SELECT service_type, COUNT(*) AS parcel_count,
                  COUNT(*) * 1.0 / SUM(COUNT(*)) OVER () AS parcel_rate
           FROM parcel GROUP BY service_type ORDER BY service_type NULLS LAST""",
    )
    event_status_distribution = fetch_rows(
        con,
        """SELECT status, COUNT(*) AS event_count,
                  COUNT(*) * 1.0 / SUM(COUNT(*)) OVER () AS event_rate
           FROM tracking GROUP BY status ORDER BY status NULLS LAST""",
    )
    final_status_distribution = fetch_rows(
        con,
        """SELECT final_status AS status, COUNT(*) AS parcel_count,
                  COUNT(*) * 1.0 / SUM(COUNT(*)) OVER () AS parcel_rate
           FROM final_tracking_state
           GROUP BY final_status ORDER BY final_status NULLS LAST""",
    )

    # Thong ke tong hop cho parcel co 0 event va cac bucket <5, 5-10, >10.
    bucket_counts = {
        "zero_events": int(event_count_distribution[0] or 0),
        "under_5": int(event_count_distribution[1] or 0),
        "from_5_to_10": int(event_count_distribution[2] or 0),
        "over_10": int(event_count_distribution[3] or 0),
        "parcels_total_including_zero_events": int(event_count_distribution[4] or 0),
        "unique_non_null_parcel_ids_included": int(event_count_distribution[4] or 0),
        "parcel_rows_with_null_id_excluded": nulls["parcel"]["parcel_id"]["null_count"],
        "over_10_parcels": high_event_parcel_count,
        "high_event_detail_file": str(output_dir / "high_event_parcels_events.csv"),
        "high_event_detail_definition": "Xuat tat ca tracking rows cua parcel co hon 10 events; co them so IN_TRANSIT va so hub IN_TRANSIT khac nhau.",
    }

    
    return {
        "service_distribution": service_distribution,
        "event_status_distribution": event_status_distribution,
        "final_status_distribution": final_status_distribution,
        "bucket_counts": bucket_counts,
    }
