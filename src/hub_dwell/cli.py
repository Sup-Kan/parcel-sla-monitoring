from __future__ import annotations

import argparse
import json
from datetime import timezone

from pyspark.sql import Window
from pyspark.sql import functions as F

from parcel_status.pipeline import parse_as_of
from storage.hadoop import default_local_output_dir, join_uri, mirror_hdfs_tree_to_local, write_json
from storage.spark import create_spark


def compute_dwell(events, cutoff_epoch_s: int):
    """Measure each IN_TRANSIT interval to the next parcel event at a cutoff."""
    order = Window.partitionBy("parcel_id").orderBy("event_time", "event_id")
    return (
        events.withColumn("next_event_time", F.lead("event_time").over(order))
        .filter(F.col("status") == "IN_TRANSIT")
        .withColumn("is_open", F.col("next_event_time").isNull())
        .withColumn(
            "dwell_s",
            F.when(~F.col("is_open"), F.col("next_event_time").cast("long") - F.col("event_time").cast("long")),
        )
        .withColumn(
            "open_age_s",
            F.when(F.col("is_open"), F.lit(cutoff_epoch_s) - F.col("event_time").cast("long")),
        )
        .select(
            "parcel_id", "event_id", "hub_id", F.col("event_time").alias("arrive_time"),
            "next_event_time", "is_open", "dwell_s", "open_age_s", "is_transition_valid",
        )
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="F04: hub dwell, open parcels and bottleneck ranking")
    parser.add_argument("--tracking", required=True, help="F01 clean/tracking Parquet on HDFS")
    parser.add_argument("--hub", required=True, help="Raw hub.parquet path on HDFS")
    parser.add_argument("--output", default="hdfs://localhost:9000/project16/serving/L")
    parser.add_argument("--local-output-dir", default=None, help="Thư mục local nhận dwell/stats; mặc định results/F04/<scale>.")
    parser.add_argument("--as-of", required=True, help="ISO-8601 timestamp with timezone")
    parser.add_argument("--min-samples", type=int, default=30)
    parser.add_argument("--top", type=int, default=10)
    args = parser.parse_args()
    local_output_dir = args.local_output_dir or default_local_output_dir("F04", args.output)
    if args.min_samples < 1 or args.top < 1:
        parser.error("min-samples and top must be >= 1")
    cutoff = parse_as_of(args.as_of).astimezone(timezone.utc)
    cutoff_epoch_s = int(cutoff.timestamp())
    spark = create_spark("PROJECT_16_F04_Hub_Dwell")
    try:
        events = spark.read.parquet(args.tracking).filter(F.col("event_time").cast("long") <= F.lit(cutoff_epoch_s))
        hub = spark.read.parquet(args.hub)
        dwell = compute_dwell(events, cutoff_epoch_s)
        label = parse_as_of(args.as_of).strftime("%Y%m%dT%H%M%S")
        destination = join_uri(args.output, "hub_dwell", f"event_asof_{label}")
        dwell.write.mode("overwrite").parquet(join_uri(destination, "dwell_events"))
        read_back = spark.read.parquet(join_uri(destination, "dwell_events"))
        closed = (read_back.filter(~F.col("is_open")).withColumn("hours", F.col("dwell_s") / 3600.0)
                  .groupBy("hub_id").agg(F.count("*").alias("n_closed"), F.expr("percentile(hours, 0.5)").alias("dwell_median_h"),
                  F.expr("percentile(hours, 0.95)").alias("dwell_p95_h"), F.avg("hours").alias("dwell_mean_h")))
        opened = read_back.filter(F.col("is_open")).groupBy("hub_id").agg(F.count("*").alias("n_open"),
                  F.expr("percentile(open_age_s / 3600.0, 0.5)").alias("open_age_median_h"),
                  F.max(F.col("open_age_s") / 3600.0).alias("open_age_max_h"))
        stats = (hub.join(closed, "hub_id", "left").join(opened, "hub_id", "left")
                 .fillna({"n_closed": 0, "n_open": 0})
                 .withColumn("backlog_ratio", F.col("n_open") / F.col("capacity_per_hour")))
        stats.write.mode("overwrite").parquet(join_uri(destination, "hub_stats"))
        saved = spark.read.parquet(join_uri(destination, "hub_stats"))
        total = read_back.count()
        open_count = read_back.filter(F.col("is_open")).count()
        negative = read_back.filter(F.col("dwell_s") < 0).count()
        top_hubs = [row.asDict() for row in saved.filter(F.col("n_closed") >= args.min_samples)
                    .orderBy(F.col("dwell_p95_h").desc()).limit(args.top).collect()]
        backlog = [row.asDict() for row in saved.filter(F.col("n_open") > 0)
                   .orderBy(F.col("backlog_ratio").desc()).limit(args.top).collect()]
        report = {"as_of": args.as_of, "output": destination, "in_transit_events": total,
                  "closed_dwell": total - open_count, "open_dwell": open_count, "negative_dwell": negative,
                  "top_hubs_by_p95": top_hubs, "top_hubs_by_backlog": backlog,
                  "min_samples": args.min_samples, "hubs_in_stats": saved.count(),
                  "spark_master": spark.sparkContext.master}
        write_json(spark, join_uri(args.output, "hub_dwell", f"event_asof_{label}.json"), report)
        local_path = mirror_hdfs_tree_to_local(
            spark, join_uri(args.output, "hub_dwell"), local_output_dir
        )
        report["local_output_dir"] = str(local_path)
        (local_path / f"event_asof_{label}.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n",
            encoding="utf-8",
        )
        print(json.dumps(report, ensure_ascii=False, indent=2, default=str))
        return 0 if negative == 0 else 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
