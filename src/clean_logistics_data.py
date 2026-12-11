#!/usr/bin/env python3
"""Validate and clean the PROJECT_16 Parquet inputs with PySpark."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

try:
    from pyspark.sql import DataFrame, SparkSession, Window
    from pyspark.sql import functions as F
    from pyspark.sql.types import (
        DoubleType, FloatType, IntegerType, LongType, ShortType,
        StringType, TimestampType, TimestampNTZType,
    )
except ImportError as exc:  # pragma: no cover - dependency guard
    raise SystemExit(
        "Thieu PySpark. Cai dat bang: python -m pip install -r requirements.txt"
    ) from exc


PROJECT_DIR = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG = PROJECT_DIR / "configs" / "audit_config.json"
TABLE_COLUMNS = {
    "hub": ["hub_id", "region", "capacity_per_hour"],
    "parcel": [
        "parcel_id", "created_time", "promised_time", "origin_hub",
        "dest_hub", "service_type", "weight_kg",
    ],
    "tracking": ["event_id", "parcel_id", "hub_id", "event_time", "ingest_time", "status"],
}
EXPECTED_TYPES = {
    "hub": {"hub_id": "string", "region": "string", "capacity_per_hour": "integer"},
    "parcel": {
        "parcel_id": "string", "created_time": "timestamp", "promised_time": "timestamp",
        "origin_hub": "string", "dest_hub": "string", "service_type": "string", "weight_kg": "double",
    },
    "tracking": {
        "event_id": "string", "parcel_id": "string", "hub_id": "string",
        "event_time": "timestamp", "ingest_time": "timestamp", "status": "string",
    },
}
ALLOWED_TRANSITIONS = {
    "CREATED": ["PICKED"],
    "PICKED": ["IN_TRANSIT"],
    "IN_TRANSIT": ["IN_TRANSIT", "OUT_FOR_DELIVERY"],
    "OUT_FOR_DELIVERY": ["DELIVERED", "FAILED"],
    "DELIVERED": [], "FAILED": ["RETURNED"], "RETURNED": [],
}


def _type_ok(data_type: Any, expected: str) -> bool:
    if expected == "string":
        return isinstance(data_type, StringType)
    if expected == "integer":
        return isinstance(data_type, (IntegerType, ShortType, LongType))
    if expected == "double":
        return isinstance(data_type, (DoubleType, FloatType))
    if expected == "timestamp":
        return isinstance(data_type, (TimestampType, TimestampNTZType))
    return False


def _read_table(spark: SparkSession, data_dir: Path, table: str) -> DataFrame:
    path = data_dir / f"{table}.parquet"
    if not path.is_file():
        raise FileNotFoundError(f"Khong tim thay file dau vao: {path}")
    frame = spark.read.parquet(str(path))
    actual = {field.name: field.dataType for field in frame.schema.fields}
    errors = []
    for name, expected in EXPECTED_TYPES[table].items():
        if name not in actual:
            errors.append(f"thieu cot {name}")
        elif not _type_ok(actual[name], expected):
            errors.append(f"cot {name}: can {expected}, nhan {actual[name].simpleString()}")
    if errors:
        raise ValueError(f"Schema {table} khong hop le: " + "; ".join(errors))
    return frame.select(*TABLE_COLUMNS[table])


def _stage_spark_compatible_inputs(
    source_dir: Path, stage_dir: Path, batch_size: int = 250_000
) -> dict[str, Any]:
    """Copy inputs in bounded Arrow batches, safely downcasting nanosecond timestamps to microseconds."""
    stage_dir.mkdir(parents=True, exist_ok=True)
    result: dict[str, Any] = {"batch_size_rows": batch_size, "tables": {}}
    for table, columns in TABLE_COLUMNS.items():
        source_path = source_dir / f"{table}.parquet"
        if not source_path.is_file():
            raise FileNotFoundError(f"Khong tim thay file dau vao: {source_path}")
        parquet = pq.ParquetFile(source_path)
        source_schema = parquet.schema_arrow
        missing = [name for name in columns if name not in source_schema.names]
        if missing:
            raise ValueError(f"Schema {table} thieu cot: {', '.join(missing)}")
        selected_schema = pa.schema([source_schema.field(name) for name in columns])
        output_path = stage_dir / f"{table}.parquet"
        writer = None
        rows = 0
        converted: set[str] = set()
        try:
            for batch in parquet.iter_batches(batch_size=batch_size, columns=columns):
                arrays = []
                fields = []
                for field, array in zip(batch.schema, batch.columns):
                    target_type = field.type
                    if pa.types.is_timestamp(target_type) and target_type.unit == "ns":
                        target_type = pa.timestamp("us", tz=target_type.tz)
                        converted.add(field.name)
                    try:
                        converted_array = array.cast(target_type, safe=True)
                    except (pa.ArrowInvalid, pa.ArrowNotImplementedError) as exc:
                        raise ValueError(
                            f"Khong the chuyen {table}.{field.name} sang Spark-compatible "
                            "microseconds ma khong mat do chinh xac."
                        ) from exc
                    arrays.append(converted_array)
                    fields.append(pa.field(field.name, target_type, nullable=field.nullable))
                converted_schema = pa.schema(fields, metadata=selected_schema.metadata)
                converted_batch = pa.RecordBatch.from_arrays(arrays, schema=converted_schema)
                if writer is None:
                    # GZIP uses Java's built-in codec; the Windows Spark runtime here lacks
                    # a loadable zstd-jni native library.
                    writer = pq.ParquetWriter(output_path, converted_schema, compression="gzip")
                writer.write_batch(converted_batch)
                rows += converted_batch.num_rows
        finally:
            if writer is not None:
                writer.close()
        result["tables"][table] = {
            "rows_staged": rows,
            "timestamp_columns_converted_ns_to_us": sorted(converted),
            "source_file_unchanged": True,
        }
    return result


def _reason_array(reasons: list[Any]) -> Any:
    return F.filter(F.array(*reasons), lambda item: item.isNotNull())


def _with_reasons(frame: DataFrame, reasons: list[tuple[str, Any]]) -> DataFrame:
    return frame.withColumn(
        "_reason_codes",
        _reason_array([F.when(condition, F.lit(code)) for code, condition in reasons]),
    )


def _write_partitioned_result(
    frame: DataFrame, output_dir: Path, table: str, disposition: str
) -> int:
    selected = frame.select(
        *TABLE_COLUMNS[table], F.col("_reason_codes").alias("reason_codes")
    ).withColumn("disposition", F.lit(disposition))
    count = selected.count()
    if count:
        selected.write.mode("append").parquet(str(output_dir / "quarantine" / table))
    return count


def _clean_dimension(
    frame: DataFrame,
    table: str,
    key: str,
    reasons: list[tuple[str, Any]],
    output_dir: Path,
) -> tuple[DataFrame, dict[str, int]]:
    row_window = Window.partitionBy(key)
    staged = _with_reasons(frame, reasons).withColumn(
        "_key_count", F.count(F.lit(1)).over(row_window)
    )
    staged = staged.withColumn(
        "_reason_codes",
        F.concat(
            F.col("_reason_codes"),
            F.when(F.col("_key_count") > 1, F.array(F.lit("DUPLICATE_PRIMARY_KEY")))
             .otherwise(F.array().cast("array<string>")),
        ),
    )
    bad = staged.filter(F.size("_reason_codes") > 0)
    duplicate_only = bad.filter(
        (F.size("_reason_codes") == 1)
        & F.array_contains(F.col("_reason_codes"), "DUPLICATE_PRIMARY_KEY")
    )
    error_rows_frame = bad.filter(~(
        (F.size("_reason_codes") == 1)
        & F.array_contains(F.col("_reason_codes"), "DUPLICATE_PRIMARY_KEY")
    ))
    good = staged.filter(F.size("_reason_codes") == 0).select(*TABLE_COLUMNS[table])
    error_rows = _write_partitioned_result(error_rows_frame, output_dir, table, "ERROR")
    duplicate_rows = _write_partitioned_result(duplicate_only, output_dir, table, "DUPLICATE")
    clean_count = good.count()
    good.write.mode("overwrite").parquet(str(output_dir / "clean" / table))
    input_rows = frame.count()
    return good, {
        "input_rows": input_rows, "valid_rows": clean_count,
        "error_rows": error_rows, "duplicate_rows": duplicate_rows,
        "accounted_rows": clean_count + error_rows + duplicate_rows,
        "accounting_matches": input_rows == clean_count + error_rows + duplicate_rows,
    }


def run_clean(data_dir: Path, output_dir: Path, config_path: Path, app_name: str) -> dict[str, Any]:
    data_dir = data_dir.resolve()
    output_dir = output_dir.resolve()
    if data_dir == output_dir or data_dir in output_dir.parents or output_dir in data_dir.parents:
        raise ValueError("Thu muc output phai nam ngoai thu muc data dau vao.")
    with config_path.open("r", encoding="utf-8") as file:
        config = json.load(file)

    output_dir.mkdir(parents=True, exist_ok=True)
    marker = output_dir / ".project16_f01_output"
    if any(output_dir.iterdir()) and not marker.is_file():
        raise ValueError(
            "Thu muc output da co noi dung va khong duoc danh dau la output cua F01; "
            "hay chon thu muc rong rieng de tranh ghi de du lieu."
        )
    marker.write_text("Managed output directory for PROJECT_16 F01.\n", encoding="utf-8")
    for part in ("clean", "quarantine", "transition_violations", "_spark_compatible_input"):
        target = output_dir / part
        if target.exists():
            import shutil
            shutil.rmtree(target)

    staging = _stage_spark_compatible_inputs(data_dir, output_dir / "_spark_compatible_input")
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.compression.codec", "gzip")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        spark_input_dir = output_dir / "_spark_compatible_input"
        raw = {name: _read_table(spark, spark_input_dir, name) for name in TABLE_COLUMNS}

        hub_reasons = [
            (f"NULL_{col.upper()}", F.col(col).isNull())
            for col in TABLE_COLUMNS["hub"]
        ]
        if config.get("valid_regions") is not None:
            hub_reasons.append(("INVALID_REGION", ~F.col("region").isin(config["valid_regions"])))
        hub_reasons.append(("CAPACITY_BELOW_MINIMUM", F.col("capacity_per_hour") < config.get("min_capacity_per_hour", 0)))
        hubs, hub_stats = _clean_dimension(raw["hub"], "hub", "hub_id", hub_reasons, output_dir)

        valid_hub_ids = hubs.select("hub_id").distinct()
        parcel_reasons = [
            (f"NULL_{col.upper()}", F.col(col).isNull())
            for col in TABLE_COLUMNS["parcel"]
        ]
        if config.get("valid_service_types") is not None:
            parcel_reasons.append(("INVALID_SERVICE_TYPE", ~F.col("service_type").isin(config["valid_service_types"])))
        parcel_reasons.append(("WEIGHT_BELOW_MINIMUM", F.col("weight_kg") < config.get("min_weight_kg", 0)))
        staged_parcels = _with_reasons(raw["parcel"], parcel_reasons)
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
        # Use the same PK uniqueness handling as hubs, retaining every source row in quarantine when the key conflicts.
        parcel_key_counts = Window.partitionBy("parcel_id")
        staged_parcels = staged_parcels.withColumn("_key_count", F.count(F.lit(1)).over(parcel_key_counts)).withColumn(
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
        parcel_error_count = _write_partitioned_result(parcel_errors, output_dir, "parcel", "ERROR")
        parcel_duplicate_count = _write_partitioned_result(parcel_duplicate_only, output_dir, "parcel", "DUPLICATE")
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
        clean_parcels.write.mode("overwrite").parquet(str(output_dir / "clean" / "parcel"))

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
        tracking = _with_reasons(tracking, tracking_reasons).withColumn(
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
        bad_count = _write_partitioned_result(base_bad, output_dir, "tracking", "ERROR")

        # For repeated identical event_id rows keep one; conflicting event_id groups were quarantined above.
        event_window = Window.partitionBy("event_id").orderBy(
            F.col("ingest_time").asc_nulls_last(), F.col("event_time").asc_nulls_last()
        )
        event_ranked = base_good.withColumn("_event_rank", F.row_number().over(event_window))
        duplicate_event_id = event_ranked.filter(F.col("_event_rank") > 1).withColumn(
            "_reason_codes", F.array(F.lit("DUPLICATE_EVENT_ID_IDENTICAL_PAYLOAD"))
        )
        event_id_unique = event_ranked.filter(F.col("_event_rank") == 1).drop("_event_rank")
        duplicate_event_count = _write_partitioned_result(duplicate_event_id, output_dir, "tracking", "DUPLICATE")

        natural_window = Window.partitionBy("parcel_id", "hub_id", "event_time", "status").orderBy(
            F.col("ingest_time").asc_nulls_last(), F.col("event_id").asc_nulls_last()
        )
        natural_ranked = event_id_unique.withColumn("_natural_rank", F.row_number().over(natural_window))
        duplicate_natural = natural_ranked.filter(F.col("_natural_rank") > 1).withColumn(
            "_reason_codes", F.array(F.lit("DUPLICATE_NATURAL_KEY"))
        )
        natural_unique = natural_ranked.filter(F.col("_natural_rank") == 1).drop("_natural_rank")
        duplicate_natural_count = _write_partitioned_result(duplicate_natural, output_dir, "tracking", "DUPLICATE")

        transitions = Window.partitionBy("parcel_id").orderBy(
            F.col("event_time").asc(), F.col("event_id").asc()
        )
        ordered = natural_unique.withColumn("_previous_status", F.lag("status").over(transitions))
        allowed_pairs = [(source, target) for source, targets in config.get("allowed_transitions", ALLOWED_TRANSITIONS).items() for target in targets]
        allowed = spark.createDataFrame(allowed_pairs, ["_from_status", "_to_status"])
        checked = ordered.join(
            F.broadcast(allowed),
            (ordered._previous_status == F.col("_from_status")) & (ordered.status == F.col("_to_status")),
            "left",
        )
        checked = checked.withColumn(
            "is_transition_valid",
            F.col("_previous_status").isNull() | F.col("_to_status").isNotNull(),
        ).drop("_from_status", "_to_status").withColumn(
            "transition_reason",
            F.when(~F.col("is_transition_valid"), F.lit("INVALID_STATUS_TRANSITION")),
        )
        # Join creates a null _to_status for disallowed edges. Preserve the flag before removing that helper.
        clean_tracking = checked.drop("_previous_status").select(
            *TABLE_COLUMNS["tracking"], "is_transition_valid", "transition_reason"
        )
        violation_rows = clean_tracking.filter(~F.col("is_transition_valid"))
        clean_tracking.write.mode("overwrite").parquet(str(output_dir / "clean" / "tracking"))
        violation_rows.write.mode("overwrite").parquet(str(output_dir / "transition_violations"))

        input_tracking = raw["tracking"].count()
        clean_tracking_count = clean_tracking.count()
        transition_violation_count = violation_rows.count()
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
            "data_dir": str(data_dir), "output_dir": str(output_dir),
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
            "tables": table_stats,
            "all_accounting_matches": all(stats["accounting_matches"] for stats in table_stats.values()),
        }
        with (output_dir / "clean_summary.json").open("w", encoding="utf-8") as file:
            json.dump(summary, file, ensure_ascii=False, indent=2)
        return summary
    finally:
        spark.stop()


def main() -> int:
    parser = argparse.ArgumentParser(description="F01: validate, deduplicate and prepare logistics Clean data with PySpark")
    parser.add_argument("--data-dir", type=Path, default=PROJECT_DIR / "data")
    parser.add_argument("--output-dir", type=Path, default=PROJECT_DIR / "clean_output")
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--app-name", default="PROJECT_16_F01_Clean")
    args = parser.parse_args()
    try:
        result = run_clean(args.data_dir, args.output_dir, args.config, args.app_name)
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        print(f"F01 CLEAN ERROR: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result["tables"], ensure_ascii=False, indent=2))
    print(f"Summary: {args.output_dir.resolve() / 'clean_summary.json'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
