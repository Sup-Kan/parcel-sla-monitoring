"""F01-style Kafka ingest, watermark deduplication, HDFS Parquet sinks."""

from __future__ import annotations

import argparse
import os

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

from storage.spark import create_spark


EVENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("parcel_id", StringType()),
    StructField("hub_id", StringType()),
    StructField("event_time", TimestampType()),
    StructField("ingest_time", TimestampType()),
    StructField("status", StringType()),
])


def main() -> int:
    parser = argparse.ArgumentParser(description="Read tracking-events from Kafka and write clean/late events to HDFS")
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "tracking-events"))
    parser.add_argument("--output", default="hdfs://localhost:9000/project16/stream/output")
    parser.add_argument("--checkpoint", default="hdfs://localhost:9000/project16/stream/checkpoints/f01")
    parser.add_argument("--lateness-minutes", type=int, default=5)
    parser.add_argument("--trigger-seconds", type=int, default=30)
    parser.add_argument("--once", action="store_true", help="Process available Kafka offsets and exit")
    args = parser.parse_args()
    if args.lateness_minutes < 1 or args.trigger_seconds < 1:
        parser.error("lateness-minutes and trigger-seconds must be >= 1")

    spark = create_spark("PROJECT_16_Kafka_F01", kafka=True)
    try:
        source = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap_servers)
            .option("subscribe", args.topic)
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "false")
            .load()
        )
        events = (
            source.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"))
            .select("e.*")
            .filter(F.col("event_id").isNotNull() & F.col("parcel_id").isNotNull() & F.col("event_time").isNotNull())
        )
        clean = (
            events.withWatermark("event_time", f"{args.lateness_minutes} minutes")
            .dropDuplicates(["event_id"])
        )
        late = events.filter(
            F.col("ingest_time") > F.col("event_time") + F.expr(f"INTERVAL {args.lateness_minutes} MINUTES")
        )
        trigger = {"availableNow": True} if args.once else {"processingTime": f"{args.trigger_seconds} seconds"}
        clean_query = (
            clean.writeStream.format("parquet").outputMode("append")
            .option("path", f"{args.output.rstrip('/')}/clean")
            .option("checkpointLocation", f"{args.checkpoint.rstrip('/')}/clean")
            .trigger(**trigger).start()
        )
        late_query = (
            late.writeStream.format("parquet").outputMode("append")
            .option("path", f"{args.output.rstrip('/')}/late_events")
            .option("checkpointLocation", f"{args.checkpoint.rstrip('/')}/late_events")
            .trigger(**trigger).start()
        )
        clean_query.awaitTermination()
        late_query.awaitTermination()
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
