"""Orchestrates the F01 Spark validation and cleaning pipeline."""

from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Any

from pyspark.sql import Window
from pyspark.sql import functions as F

from .quality import clean_dimension, with_reasons, write_partitioned_result
from .schema import TABLE_COLUMNS, read_table, stage_spark_compatible_inputs
from storage.hadoop import delete, join_uri, list_names, mkdirs, mirror_hdfs_tree_to_local, paths_overlap, prepare_hdfs_inputs, write_json, write_text
from storage.spark import create_spark

ALLOWED_TRANSITIONS = {
    "CREATED": ["PICKED"], "PICKED": ["IN_TRANSIT"],
    "IN_TRANSIT": ["IN_TRANSIT", "OUT_FOR_DELIVERY"],
    "OUT_FOR_DELIVERY": ["DELIVERED", "FAILED"],
    "DELIVERED": [], "FAILED": ["RETURNED"], "RETURNED": [],
}


def mark_transition_validity(tracking, allowed_transitions):
    """Flag illegal parcel transitions, including a non-CREATED first event."""
    transitions = Window.partitionBy("parcel_id").orderBy(
        F.col("event_time").asc(), F.col("event_id").asc()
    )
    ordered = tracking.withColumn("_previous_status", F.lag("status").over(transitions))
    allowed_pair = F.lit(False)
    for source, targets in allowed_transitions.items():
        for target in targets:
            allowed_pair = allowed_pair | (
                (F.col("_previous_status") == F.lit(source))
                & (F.col("status") == F.lit(target))
            )
    first_event_valid = F.col("status") == F.lit("CREATED")
    return (
        ordered.withColumn(
            "is_transition_valid",
            F.when(F.col("_previous_status").isNull(), first_event_valid)
            .otherwise(allowed_pair),
        )
        .withColumn(
            "transition_reason",
            F.when(~F.col("is_transition_valid"), F.lit("INVALID_STATUS_TRANSITION")),
        )
        .drop("_previous_status")
    )


def run_clean(
    data_dir: str | Path,
    output_dir: str | Path,
    config_path: Path,
    app_name: str,
    local_output_dir: str | Path | None = None,
) -> dict[str, Any]:
    data_dir = str(data_dir)
    output_dir = str(output_dir)
    if paths_overlap(data_dir, output_dir):
        raise ValueError("Output phải nằm tách biệt với thư mục data đầu vào.")
    with config_path.open("r", encoding="utf-8") as file:
        config = json.load(file)

    spark = create_spark(app_name)
    output_uri = output_dir.rstrip("/")
    marker = join_uri(output_uri, ".project16_f01_output")
    try:
        mkdirs(spark, output_uri)
        names = list_names(spark, output_uri)
        if names and ".project16_f01_output" not in names:
            raise ValueError("Output F01 đã có dữ liệu và không được đánh dấu; hãy chọn output riêng/rỗng.")
        write_text(spark, marker, "Managed output directory for PROJECT_16 F01.\n")
        for part in ("clean", "quarantine", "transition_violations", "_spark_compatible_input"):
            delete(spark, join_uri(output_uri, part))
        spark_input_dir, stage_temp = prepare_hdfs_inputs(spark, data_dir, output_uri)
        staging = {"temporary_hdfs_stage": spark_input_dir, "removed_after_run": True}
    except Exception:
        spark.stop()
        raise
    try:
        raw = {name: read_table(spark, spark_input_dir, name) for name in TABLE_COLUMNS}

        hub_reasons = [
            (f"NULL_{col.upper()}", F.col(col).isNull())
            for col in TABLE_COLUMNS["hub"]
        ]
        if config.get("valid_regions") is not None:
            hub_reasons.append(("INVALID_REGION", ~F.col("region").isin(config["valid_regions"])))
        hub_reasons.append(("CAPACITY_BELOW_MINIMUM", F.col("capacity_per_hour") < config.get("min_capacity_per_hour", 0)))
        hubs, hub_stats = clean_dimension(raw["hub"], "hub", "hub_id", hub_reasons, output_dir)

        valid_hub_ids = hubs.select("hub_id").distinct()
        parcel_reasons = [
            (f"NULL_{col.upper()}", F.col(col).isNull())
            for col in TABLE_COLUMNS["parcel"]
        ]
        if config.get("valid_service_types") is not None:
            parcel_reasons.append(("INVALID_SERVICE_TYPE", ~F.col("service_type").isin(config["valid_service_types"])))
        parcel_reasons.append(("WEIGHT_BELOW_MINIMUM", F.col("weight_kg") < config.get("min_weight_kg", 0)))
        staged_parcels = with_reasons(raw["parcel"], parcel_reasons)
        missing_origin = staged_parcels.select("parcel_id", "origin_hub").join(
            valid_hub_ids.withColumnRenamed("hub_id", "_valid_origin"),
            F.col("origin_hub") == F.col("_valid_origin"), "left_anti",
        ).select("parcel_id").distinct().withColumn("_bad_origin", F.lit(True))
        staged_parcels = staged_parcels.join(missing_origin, "parcel_id", "left").withColumn(
            "_reason_codes",
            F.concat(F.col("_reason_codes"), F.when(F.col("_bad_origin") == True, F.array(F.lit("INVALID_ORIGIN_HUB"))).otherwise(F.array().cast("array<string>"))),
        ).drop("_bad_origin")
        missing_dest = staged_parcels.select("parcel_id", "dest_hub").join(
            valid_hub_ids.withColumnRenamed("hub_id", "_valid_dest"),
            F.col("dest_hub") == F.col("_valid_dest"), "left_anti",
        ).select("parcel_id").distinct().withColumn("_bad_dest", F.lit(True))
        staged_parcels = staged_parcels.join(missing_dest, "parcel_id", "left").withColumn(
            "_reason_codes",
            F.concat(F.col("_reason_codes"), F.when(F.col("_bad_dest") == True, F.array(F.lit("INVALID_DEST_HUB"))).otherwise(F.array().cast("array<string>"))),
        ).drop("_bad_dest")
        parcel_key_counts = Window.partitionBy("parcel_id")
        staged_parcels = staged_parcels.withColumn(
            "_key_count", F.count(F.lit(1)).over(parcel_key_counts)
        ).withColumn(
            "_reason_codes",
            F.concat(F.col("_reason_codes"), F.when(F.col("_key_count") > 1, F.array(F.lit("DUPLICATE_PRIMARY_KEY"))).otherwise(F.array().cast("array<string>"))),
        )
        bad_parcels = staged_parcels.filter(F.size("_reason_codes") > 0)
        clean_parcels = staged_parcels.filter(F.size("_reason_codes") == 0).select(*TABLE_COLUMNS["parcel"])
        parcel_duplicate_only = bad_parcels.filter(
            (F.size("_reason_codes") == 1)
            & F.array_contains(F.col("_reason_codes"), "DUPLICATE_PRIMARY_KEY")
        )
        parcel_errors = bad_parcels.filter(~(
            (F.size("_reason_codes") == 1)
            & F.array_contains(F.col("_reason_codes"), "DUPLICATE_PRIMARY_KEY")
        ))
        parcel_error_count = write_partitioned_result(parcel_errors, output_dir, "parcel", "ERROR")
        parcel_duplicate_count = write_partitioned_result(parcel_duplicate_only, output_dir, "parcel", "DUPLICATE")
        clean_parcel_count = clean_parcels.count()
        parcel_input_count = raw["parcel"].count()
        parcel_stats = {
            "input_rows": parcel_input_count,
            "valid_rows": clean_parcel_count,
            "error_rows": parcel_error_count,
            "duplicate_rows": parcel_duplicate_count,
            "accounted_rows": clean_parcel_count + parcel_error_count + parcel_duplicate_count,
            "accounting_matches": parcel_input_count == clean_parcel_count + parcel_error_count + parcel_duplicate_count,
        }
        clean_parcels.write.mode("overwrite").parquet(join_uri(output_uri, "clean", "parcel"))

        valid_parcel_ids = clean_parcels.select("parcel_id").distinct()
        event_id_conflicts = (
            raw["tracking"].groupBy("event_id")
            .agg(F.countDistinct(F.struct(*[F.col(c) for c in TABLE_COLUMNS["tracking"] if c != "event_id"])).alias("payloads"))
            .filter(F.col("event_id").isNotNull() & (F.col("payloads") > 1))
            .select("event_id").withColumn("_conflicting_id", F.lit(True))
        )
        tracking = raw["tracking"].join(event_id_conflicts, "event_id", "left")
        tracking_reasons = [
            (f"NULL_{col.upper()}", F.col(col).isNull()) for col in TABLE_COLUMNS["tracking"]
        ]
        if config.get("valid_statuses") is not None:
            tracking_reasons.append(("INVALID_STATUS", ~F.col("status").isin(config["valid_statuses"])))
        tracking = with_reasons(tracking, tracking_reasons).withColumn(
            "_reason_codes",
            F.concat(F.col("_reason_codes"), F.when(F.col("_conflicting_id") == True, F.array(F.lit("CONFLICTING_EVENT_ID"))).otherwise(F.array().cast("array<string>"))),
        ).drop("_conflicting_id")
        valid_hub_ids = hubs.select("hub_id").distinct()
        tracking = tracking.join(valid_parcel_ids.withColumnRenamed("parcel_id", "_valid_parcel"), F.col("parcel_id") == F.col("_valid_parcel"), "left")
        tracking = tracking.join(valid_hub_ids.withColumnRenamed("hub_id", "_valid_hub"), F.col("hub_id") == F.col("_valid_hub"), "left")
        tracking = tracking.withColumn(
            "_reason_codes",
            F.concat(
                F.col("_reason_codes"),
                F.when(F.col("_valid_parcel").isNull(), F.array(F.lit("INVALID_PARCEL_FK"))).otherwise(F.array().cast("array<string>")),
                F.when(F.col("_valid_hub").isNull(), F.array(F.lit("INVALID_HUB_FK"))).otherwise(F.array().cast("array<string>")),
            ),
        ).drop("_valid_parcel", "_valid_hub")

        base_bad = tracking.filter(F.size("_reason_codes") > 0)
        base_good = tracking.filter(F.size("_reason_codes") == 0)
        bad_count = write_partitioned_result(base_bad, output_dir, "tracking", "ERROR")
        event_window = Window.partitionBy("event_id").orderBy(
            F.col("ingest_time").asc_nulls_last(), F.col("event_time").asc_nulls_last()
        )
        event_ranked = base_good.withColumn("_event_rank", F.row_number().over(event_window))
        duplicate_event_id = event_ranked.filter(F.col("_event_rank") > 1).withColumn(
            "_reason_codes", F.array(F.lit("DUPLICATE_EVENT_ID_IDENTICAL_PAYLOAD"))
        )
        event_id_unique = event_ranked.filter(F.col("_event_rank") == 1).drop("_event_rank")
        duplicate_event_count = write_partitioned_result(duplicate_event_id, output_dir, "tracking", "DUPLICATE")
        natural_window = Window.partitionBy("parcel_id", "hub_id", "event_time", "status").orderBy(
            F.col("ingest_time").asc_nulls_last(), F.col("event_id").asc_nulls_last()
        )
        natural_ranked = event_id_unique.withColumn("_natural_rank", F.row_number().over(natural_window))
        duplicate_natural = natural_ranked.filter(F.col("_natural_rank") > 1).withColumn(
            "_reason_codes", F.array(F.lit("DUPLICATE_NATURAL_KEY"))
        )
        natural_unique = natural_ranked.filter(F.col("_natural_rank") == 1).drop("_natural_rank")
        duplicate_natural_count = write_partitioned_result(duplicate_natural, output_dir, "tracking", "DUPLICATE")

        checked = mark_transition_validity(
            natural_unique, config.get("allowed_transitions", ALLOWED_TRANSITIONS)
        )
        clean_tracking = checked.select(
            *TABLE_COLUMNS["tracking"], "is_transition_valid", "transition_reason"
        )
        violation_rows = clean_tracking.filter(~F.col("is_transition_valid"))
        clean_tracking.write.mode("overwrite").parquet(join_uri(output_uri, "clean", "tracking"))
        violation_rows.write.mode("overwrite").parquet(join_uri(output_uri, "transition_violations"))

        input_tracking = raw["tracking"].count()
        clean_tracking_count = clean_tracking.count()
        transition_violation_count = violation_rows.count()

        # Event-grain join: each cleaned tracking event is enriched with its parcel
        # and the hub where that event occurred. Clean dimensions have unique keys;
        # the earlier FK checks ensure the inner joins preserve every Clean event.
        joined_path = join_uri(output_uri, "clean", "parcel_tracking_hub")
        tracking_alias = clean_tracking.alias("t")
        parcel_alias = clean_parcels.alias("p")
        hub_alias = hubs.alias("h")
        joined = (
            tracking_alias
            .join(parcel_alias, F.col("t.parcel_id") == F.col("p.parcel_id"), "inner")
            .join(hub_alias, F.col("t.hub_id") == F.col("h.hub_id"), "inner")
            .select(
                F.col("t.event_id").alias("event_id"),
                F.col("t.parcel_id").alias("parcel_id"),
                F.col("t.hub_id").alias("hub_id"),
                F.col("t.event_time").alias("event_time"),
                F.col("t.ingest_time").alias("ingest_time"),
                F.col("t.status").alias("status"),
                F.col("p.created_time").alias("created_time"),
                F.col("p.promised_time").alias("promised_time"),
                F.col("p.origin_hub").alias("origin_hub"),
                F.col("p.dest_hub").alias("dest_hub"),
                F.col("p.service_type").alias("service_type"),
                F.col("p.weight_kg").alias("weight_kg"),
                F.col("h.region").alias("hub_region"),
                F.col("h.capacity_per_hour").alias("hub_capacity_per_hour"),
                F.col("t.is_transition_valid").alias("is_transition_valid"),
                F.col("t.transition_reason").alias("transition_reason"),
            )
        )
        joined_rows = joined.count()
        joined.write.mode("overwrite").parquet(joined_path)
        join_row_count_matches = joined_rows == clean_tracking_count
        if not join_row_count_matches:
            raise ValueError(
                f"Join parcel-tracking-hub cho {joined_rows:,} rows, "
                f"nhung tracking Clean co {clean_tracking_count:,} rows."
            )

        tracking_stats = {
            "input_rows": input_tracking,
            "valid_rows": clean_tracking_count,
            "error_rows": bad_count,
            "duplicate_event_id_rows": duplicate_event_count,
            "duplicate_natural_key_rows": duplicate_natural_count,
            "duplicate_rows": duplicate_event_count + duplicate_natural_count,
            "clean_rows_including_transition_flags": clean_tracking_count,
            "transition_violation_rows_flagged_in_clean": transition_violation_count,
        }
        table_stats = {"hub": hub_stats, "parcel": parcel_stats, "tracking": tracking_stats}
        tracking_accounted = bad_count + duplicate_event_count + duplicate_natural_count + clean_tracking_count
        tracking_stats["accounted_rows"] = tracking_accounted
        tracking_stats["accounting_matches"] = input_tracking == tracking_accounted
        summary = {
            "data_dir": str(data_dir), "output_dir": output_uri,
            "spark_version": spark.version,
            "timestamp_session_timezone": "UTC",
            "timestamp_staging": staging,
            "dedup_policy": {
                "natural_key": ["parcel_id", "hub_id", "event_time", "status"],
                "retained_row_order": ["ingest_time ASC NULLS LAST", "event_id ASC NULLS LAST"],
                "conflicting_event_id": "Quarantine every row sharing an event_id when the remaining payload differs.",
                "identical_event_id": "Keep earliest ingest_time, then earliest event_time; quarantine the other copies.",
            },
            "transition_policy": "Keep transition-invalid rows in clean/tracking with is_transition_valid=false; also export them separately.",
            "join": {
            "output_path": joined_path,
                "grain": "one row per cleaned tracking event",
                "join_type": "inner",
                "join_keys": ["tracking.parcel_id = parcel.parcel_id", "tracking.hub_id = hub.hub_id"],
                "input_tracking_rows": clean_tracking_count,
                "joined_rows": joined_rows,
                "row_count_matches_tracking": join_row_count_matches,
                "columns": [field.name for field in joined.schema.fields],
            },
            "tables": table_stats,
            "all_accounting_matches": all(stats["accounting_matches"] for stats in table_stats.values()),
        }
        write_json(spark, join_uri(output_uri, "clean_summary.json"), summary)
        if local_output_dir is not None:
            local_path = mirror_hdfs_tree_to_local(spark, output_uri, local_output_dir)
            summary["local_output_dir"] = str(local_path)
            (local_path / "clean_summary.json").write_text(
                json.dumps(summary, ensure_ascii=False, indent=2, default=str) + "\n",
                encoding="utf-8",
            )
        return summary
    finally:
        delete(spark, join_uri(output_uri, "_spark_compatible_input"))
        shutil.rmtree(stage_temp, ignore_errors=True)
        spark.stop()
