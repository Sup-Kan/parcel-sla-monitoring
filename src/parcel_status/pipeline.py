"""Compute parcel state and late classification at an explicit as_of cutoff."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import Window
from pyspark.sql import functions as F

from storage.hadoop import delete, join_uri, list_names, mkdirs, mirror_hdfs_tree_to_local, paths_overlap, write_json, write_text
from storage.spark import create_spark


PARCEL_COLUMNS = {
    "parcel_id", "created_time", "promised_time", "origin_hub", "dest_hub",
    "service_type", "weight_kg",
}
EVENT_COLUMNS = {
    "event_id", "parcel_id", "event_time", "ingest_time", "status",
    "is_transition_valid",
}
TERMINAL_STATUSES = ["DELIVERED", "FAILED", "RETURNED"]


def parse_as_of(value: str) -> datetime:
    """Parse an ISO-8601 timestamp and require an explicit UTC offset."""
    normalized = value.strip()
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise ValueError("--as-of harus berupa waktu ISO-8601, mis. 2026-12-12T00:00:00Z") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("--as-of wajib menyertakan zona waktu, mis. Z atau +07:00")
    return parsed


def _validate_columns(frame, required: set[str], label: str) -> None:
    missing = sorted(required - set(frame.columns))
    if missing:
        raise ValueError(f"Schema {label} thiếu cột: {', '.join(missing)}")


def compute_states(parcels, events, as_of: datetime):
    """Calculate parcel status and SLA state from eligible event-time records."""
    as_of_utc = as_of.astimezone(timezone.utc)
    cutoff_epoch_us = int(as_of_utc.timestamp() * 1_000_000)
    cutoff = F.expr(f"timestamp_micros({cutoff_epoch_us})")
    eligible = events.filter(F.col("event_time").cast("long") <= F.lit(cutoff_epoch_us // 1_000_000))
    order = Window.partitionBy("parcel_id").orderBy(
        F.col("event_time").desc_nulls_last(), F.col("event_id").desc_nulls_last()
    )
    latest = (
        eligible.withColumn("_rank", F.row_number().over(order))
        .filter(F.col("_rank") == 1)
        .select(
            "parcel_id",
            F.col("status").alias("final_status"),
            F.col("event_time").alias("final_event_time"),
            F.col("event_id").alias("final_event_id"),
            F.col("is_transition_valid").alias("final_transition_valid"),
        )
    )
    delivered_times = (
        eligible.filter(F.col("status") == "DELIVERED")
        .groupBy("parcel_id")
        .agg(F.min("event_time").alias("delivered_time"))
    )
    return (
        parcels.join(latest, "parcel_id", "left")
        .join(delivered_times, "parcel_id", "left")
        .withColumn("final_status", F.coalesce(F.col("final_status"), F.lit("NO_EVENT")))
        .withColumn("as_of", cutoff.cast("timestamp"))
        .withColumn("is_terminal", F.col("final_status").isin(TERMINAL_STATUSES))
        .withColumn(
            "is_late",
            F.coalesce(F.col("delivered_time") > F.col("promised_time"), F.lit(False))
            | (~F.col("final_status").isin(TERMINAL_STATUSES) & (F.col("as_of") > F.col("promised_time"))),
        )
        .withColumn(
            "late_reason",
            F.when(F.col("delivered_time") > F.col("promised_time"), F.lit("DELIVERED_AFTER_PROMISE"))
            .when(
                ~F.col("final_status").isin(TERMINAL_STATUSES) & (F.col("as_of") > F.col("promised_time")),
                F.lit("UNFINISHED_AFTER_PROMISE"),
            ),
        )
    )


def run_f02(
    f01_output_dir: str | Path,
    output_dir: str | Path,
    as_of_value: str,
    app_name: str = "PROJECT_16_F02_Parcel_Status",
    local_output_dir: str | Path | None = None,
) -> dict[str, Any]:
    """Read F01 Clean Parquet and write F02 parcel-level Parquet reports."""
    f01_output_dir = str(f01_output_dir).rstrip("/")
    output_dir = str(output_dir).rstrip("/")
    if paths_overlap(f01_output_dir, output_dir):
        raise ValueError("Thư mục output F02 phải tách biệt với output F01.")
    as_of = parse_as_of(as_of_value)
    parcel_path = join_uri(f01_output_dir, "clean", "parcel")
    event_path = join_uri(f01_output_dir, "clean", "parcel_tracking_hub")
    spark = create_spark(app_name)
    marker = join_uri(output_dir, ".project16_parcel_status_output")
    mkdirs(spark, output_dir)
    names = list_names(spark, output_dir)
    if names and ".project16_parcel_status_output" not in names:
        spark.stop()
        raise ValueError("Output F02 đã có dữ liệu và không được đánh dấu; hãy chọn output riêng/rỗng.")
    write_text(spark, marker, "Managed output directory for PROJECT_16 F02.\n")
    for part in ("parcel_status", "late_parcels", "failed_parcels", "returned_parcels"):
        delete(spark, join_uri(output_dir, part))
    try:
        parcels_all = spark.read.parquet(parcel_path)
        events_all = spark.read.parquet(event_path)
        _validate_columns(parcels_all, PARCEL_COLUMNS, "clean/parcel")
        _validate_columns(events_all, EVENT_COLUMNS, "clean/parcel_tracking_hub")
        parcels = parcels_all.select(*sorted(PARCEL_COLUMNS))
        events = events_all.select(*sorted(EVENT_COLUMNS))

        # F02 is an event-time snapshot; ingest_time remains available for late-arrival analysis.
        states = compute_states(parcels, events, as_of)
        states.write.mode("overwrite").parquet(join_uri(output_dir, "parcel_status"))
        late = states.filter(F.col("is_late"))
        failed = states.filter(F.col("final_status") == "FAILED")
        returned = states.filter(F.col("final_status") == "RETURNED")
        late.write.mode("overwrite").parquet(join_uri(output_dir, "late_parcels"))
        failed.write.mode("overwrite").parquet(join_uri(output_dir, "failed_parcels"))
        returned.write.mode("overwrite").parquet(join_uri(output_dir, "returned_parcels"))

        total = states.count()
        status_counts = {
            row["final_status"]: row["count"]
            for row in states.groupBy("final_status").count().collect()
        }
        summary = {
            "f01_output_dir": str(f01_output_dir),
            "output_dir": str(output_dir),
            "spark_version": spark.version,
            "as_of": as_of.isoformat(),
            "cutoff_policy": "Include event when event_time <= as_of. ingest_time is not used as a cutoff; this is an event-time state snapshot.",
            "event_order": ["event_time ASC", "event_id ASC"],
            "terminal_statuses": TERMINAL_STATUSES,
            "failed_policy": "FAILED is terminal when it is the latest eligible event; a later RETURNED event makes RETURNED the final status.",
            "late_policy": "Late when delivered_time > promised_time OR the parcel is nonterminal and as_of > promised_time. FAILED and RETURNED are terminal.",
            "transition_policy": "Use all F01 Clean joined events, including rows flagged is_transition_valid=false; the flag on the final event is retained for review.",
            "parcel_rows": total,
            "status_counts": status_counts,
            "late_parcel_count": late.count(),
            "failed_parcel_count": failed.count(),
            "returned_parcel_count": returned.count(),
            "no_event_parcel_count": status_counts.get("NO_EVENT", 0),
            "outputs": {
                "parcel_status": join_uri(output_dir, "parcel_status"),
                "late_parcels": join_uri(output_dir, "late_parcels"),
                "failed_parcels": join_uri(output_dir, "failed_parcels"),
                "returned_parcels": join_uri(output_dir, "returned_parcels"),
            },
        }
        write_json(spark, join_uri(output_dir, "parcel_status_summary.json"), summary)
        if local_output_dir is not None:
            local_path = mirror_hdfs_tree_to_local(
                spark,
                output_dir,
                local_output_dir,
                include=["parcel_status", "late_parcels", "failed_parcels", "returned_parcels", "parcel_status_summary.json"],
            )
            summary["local_output_dir"] = str(local_path)
            (local_path / "parcel_status_summary.json").write_text(
                json.dumps(summary, ensure_ascii=False, indent=2, default=str) + "\n",
                encoding="utf-8",
            )
        return summary
    finally:
        spark.stop()
