"""Input schema validation and Spark-compatible timestamp staging."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    DoubleType, FloatType, IntegerType, LongType, ShortType,
    StringType, TimestampType, TimestampNTZType,
)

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


def type_matches(data_type: Any, expected: str) -> bool:
    if expected == "string":
        return isinstance(data_type, StringType)
    if expected == "integer":
        return isinstance(data_type, (IntegerType, ShortType, LongType))
    if expected == "double":
        return isinstance(data_type, (DoubleType, FloatType))
    if expected == "timestamp":
        return isinstance(data_type, (TimestampType, TimestampNTZType))
    return False


def read_table(spark: SparkSession, data_dir: str | Path, table: str) -> DataFrame:
    base = str(data_dir)
    if "://" in base:
        trimmed = base.rstrip("/\\")
        path = f"{trimmed}/{table}.parquet"
    else:
        path = str(Path(base) / f"{table}.parquet")
    frame = spark.read.parquet(path)
    actual = {field.name: field.dataType for field in frame.schema.fields}
    errors = []
    for name, expected in EXPECTED_TYPES[table].items():
        if name not in actual:
            errors.append(f"thieu cot {name}")
        elif not type_matches(actual[name], expected):
            errors.append(f"cot {name}: can {expected}, nhan {actual[name].simpleString()}")
    if errors:
        raise ValueError(f"Schema {table} khong hop le: " + "; ".join(errors))
    return frame.select(*TABLE_COLUMNS[table])


def stage_spark_compatible_inputs(
    source_dir: Path, stage_dir: Path, batch_size: int = 250_000
) -> dict[str, Any]:
    """Copy inputs in bounded Arrow batches, safely downcasting ns timestamps to us."""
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
                    # GZIP uses Java's built-in codec; Windows Spark may lack zstd-jni.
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
