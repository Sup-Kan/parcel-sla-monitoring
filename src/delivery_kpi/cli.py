from __future__ import annotations

import argparse
import json
from pathlib import Path

from pyspark.sql import functions as F

from storage.hadoop import default_local_output_dir, join_uri, mirror_hdfs_tree_to_local, write_json
from storage.spark import create_spark

SPECS = [("overall", []), ("region", ["region"]), ("service_type", ["service_type"]),
         ("day", ["day"]), ("day_region", ["day", "region"]),
         ("day_service", ["day", "service_type"]),
         ("region_service", ["region", "service_type"]),
         ("day_region_service", ["day", "region", "service_type"])]
DIMS = ["day", "region", "service_type"]


def main() -> int:
    parser = argparse.ArgumentParser(description="F03: on-time rate and delivered lead-time percentiles")
    parser.add_argument("--status", required=True, help="F02 parcel_status Parquet snapshot on HDFS")
    parser.add_argument("--hub", required=True, help="Raw hub.parquet path on HDFS")
    parser.add_argument("--output", default="hdfs://localhost:9000/project16/serving/L")
    parser.add_argument("--local-output-dir", default=None, help="Thư mục local nhận KPI; mặc định results/F03/<scale>.")
    parser.add_argument("--region-by", choices=["dest", "origin"], default="dest")
    parser.add_argument("--day-by", choices=["delivered", "created"], default="delivered")
    parser.add_argument("--exclude-invalid", action="store_true")
    args = parser.parse_args()
    local_output_dir = args.local_output_dir or default_local_output_dir("F03", args.output)
    spark = create_spark("PROJECT_16_F03_Delivery_KPI")
    try:
        status = spark.read.parquet(args.status)
        hubs = spark.read.parquet(args.hub)
        delivered = status.filter(F.col("final_status") == "DELIVERED")
        if args.exclude_invalid:
            delivered = delivered.filter(F.col("final_transition_valid"))
        hub_key = "dest_hub" if args.region_by == "dest" else "origin_hub"
        data = delivered.join(F.broadcast(hubs.select(F.col("hub_id").alias("_hub"), F.col("region"))),
                              F.col(hub_key) == F.col("_hub"), "left")
        data = data.withColumn("region", F.coalesce(F.col("region"), F.lit("UNKNOWN")))
        day_column = "delivered_time" if args.day_by == "delivered" else "created_time"
        data = (data.withColumn("day", F.date_format(day_column, "yyyy-MM-dd"))
                .withColumn("lead_hours", (F.col("delivered_time").cast("long") - F.col("created_time").cast("long")) / 3600.0)
                .withColumn("on_time", (F.col("delivered_time") <= F.col("promised_time")).cast("int")))
        aggregates = [F.count("*").alias("n_delivered"), F.sum("on_time").alias("n_on_time"),
                      F.avg("on_time").alias("on_time_rate"),
                      F.expr("percentile(lead_hours, 0.5)").alias("lead_median_h"),
                      F.expr("percentile(lead_hours, 0.95)").alias("lead_p95_h"), F.avg("lead_hours").alias("lead_mean_h")]
        output = None
        for level, dims in SPECS:
            group = data.groupBy(*dims).agg(*aggregates) if dims else data.agg(*aggregates)
            group = group.withColumn("level", F.lit(level))
            for dimension in DIMS:
                if dimension not in dims:
                    group = group.withColumn(dimension, F.lit(None).cast("string"))
            group = group.select("level", *DIMS, "n_delivered", "n_on_time", "on_time_rate", "lead_median_h", "lead_p95_h", "lead_mean_h")
            output = group if output is None else output.unionByName(group)
        snapshot = Path(args.status.rstrip("/\\")).name
        destination = join_uri(args.output, "delivery_kpi", snapshot)
        output.write.mode("overwrite").parquet(destination)
        stored = spark.read.parquet(destination)
        overall = stored.filter(F.col("level") == "overall").first().asDict()
        checks = {}
        for level, _ in SPECS:
            checks[level] = stored.filter(F.col("level") == level).agg(F.sum("n_delivered")).first()[0] == overall["n_delivered"]
        report = {"snapshot": args.status, "output": destination, "region_by": args.region_by,
                  "day_by": args.day_by, "exclude_invalid": args.exclude_invalid,
                  "overall": overall, "level_sums_equal_total": checks, "all_levels_add_up": all(checks.values()),
                  "spark_master": spark.sparkContext.master}
        write_json(spark, join_uri(args.output, "delivery_kpi", f"{snapshot}.json"), report)
        local_path = mirror_hdfs_tree_to_local(
            spark, join_uri(args.output, "delivery_kpi"), local_output_dir
        )
        report["local_output_dir"] = str(local_path)
        (local_path / f"{snapshot}.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n",
            encoding="utf-8",
        )
        print(json.dumps(report, ensure_ascii=False, indent=2, default=str))
        return 0 if report["all_levels_add_up"] else 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
