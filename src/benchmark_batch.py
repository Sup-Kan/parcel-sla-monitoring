"""Benchmark one identical Spark join-and-aggregate query at S/M/L."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import statistics
import tempfile
import time
from pathlib import Path

import pyspark
from pyspark.sql import SparkSession, functions as F

from cleaning.schema import stage_spark_compatible_inputs


CONFIGS = {
    "baseline": {"aqe": False, "shuffle": 200, "broadcast_hub": False},
    "broadcast": {"aqe": False, "shuffle": 200, "broadcast_hub": True},
    "aqe": {"aqe": True, "shuffle": 200, "broadcast_hub": False},
    "shuffle16": {"aqe": False, "shuffle": 16, "broadcast_hub": False},
}


def local_spark_path(path: Path) -> str:
    """Qualify a staged local file so Spark does not resolve it against HDFS."""
    resolved = path.resolve()
    if os.name == "nt":
        return f"file:///{resolved.as_posix()}"
    return resolved.as_uri()


def run_query(spark, root: Path, broadcast_hub: bool):
    tracking = spark.read.parquet(local_spark_path(root / "tracking.parquet"))
    parcels = spark.read.parquet(local_spark_path(root / "parcel.parquet"))
    hubs = spark.read.parquet(local_spark_path(root / "hub.parquet")).select("hub_id", "region")
    if broadcast_hub:
        hubs = F.broadcast(hubs)
    return (
        tracking.join(parcels, "parcel_id", "inner")
        .join(hubs, "hub_id", "left")
        .groupBy(F.to_date("event_time").alias("day"), "region", "service_type", "status")
        .agg(F.count("*").alias("events"))
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", type=Path, default=Path("data"))
    parser.add_argument("--out", type=Path, default=Path("benchmark_out"))
    parser.add_argument("--sizes", nargs="+", choices=["S", "M", "L"], default=["S", "M", "L"])
    parser.add_argument("--configs", nargs="+", choices=list(CONFIGS), default=list(CONFIGS))
    parser.add_argument("--reps", type=int, default=3)
    parser.add_argument("--master", default="local[4]")
    args = parser.parse_args()
    if args.reps < 3:
        parser.error("--reps phải >= 3 theo yêu cầu benchmark")
    args.out.mkdir(parents=True, exist_ok=True)
    rows = []
    machine = {"platform": platform.platform(), "python": platform.python_version(), "pyspark": pyspark.__version__,
               "logical_cpus": os.cpu_count(), "master": args.master}
    staging_temp = tempfile.TemporaryDirectory(prefix="p16-benchmark-stage-")
    staged_roots = {}
    stage_seconds = {}
    for size in args.sizes:
        started = time.perf_counter()
        staged = Path(staging_temp.name) / size
        stage_spark_compatible_inputs(args.data_root / size, staged)
        staged_roots[size] = staged
        stage_seconds[size] = round(time.perf_counter() - started, 3)

    for name in args.configs:
        config = CONFIGS[name]
        init_started = time.perf_counter()
        spark = (SparkSession.builder.appName(f"PROJECT16_BENCH_{name}").master(args.master)
                 .config("spark.sql.session.timeZone", "UTC")
                 .config("spark.sql.adaptive.enabled", str(config["aqe"]).lower())
                 .config("spark.sql.shuffle.partitions", str(config["shuffle"]))
                 .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "1g"))
                 .getOrCreate())
        spark.sparkContext.setLogLevel("ERROR")
        try:
            spark.range(1).count()  # exclude JVM startup from query times
            init_seconds = round(time.perf_counter() - init_started, 3)
            for size in args.sizes:
                raw_root = args.data_root / size
                root = staged_roots[size]
                missing = [name for name in ("tracking.parquet", "parcel.parquet", "hub.parquet") if not (raw_root / name).exists()]
                if missing:
                    raise FileNotFoundError(f"{raw_root} thiếu {', '.join(missing)}")
                sizes_mb = round(sum((raw_root / name).stat().st_size for name in
                                     ("tracking.parquet", "parcel.parquet", "hub.parquet")) / 2**20, 2)
                input_files = 3
                input_partitions = spark.read.parquet(local_spark_path(root / "tracking.parquet")).rdd.getNumPartitions()
                times, signature = [], None
                for _ in range(args.reps):
                    started = time.perf_counter()
                    result = run_query(spark, root, config["broadcast_hub"])
                    current = tuple(sorted((str(r.day), r.region, r.service_type, r.status, r.events)
                                           for r in result.collect()))
                    times.append(time.perf_counter() - started)
                    if signature is not None and current != signature:
                        raise RuntimeError(f"Kết quả lệch giữa các lần chạy: {name}/{size}")
                    signature = current
                median = statistics.median(times)
                input_events = sum(row[-1] for row in signature)
                signature_hash = hashlib.sha256(json.dumps(signature, ensure_ascii=False).encode("utf-8")).hexdigest()
                rows.append({"size": size, "config": name, "init_seconds": init_seconds,
                             "runs_seconds": [round(x, 3) for x in times],
                             "median_seconds": round(median, 3), "records_per_second": round(input_events / median),
                             "input_events": input_events, "input_mb": sizes_mb, "input_files": input_files,
                             "tracking_partitions": input_partitions, "staging_seconds": stage_seconds[size],
                             "aqe": config["aqe"],
                             "broadcast_hub": config["broadcast_hub"], "shuffle_partitions": config["shuffle"],
                             "result_groups": len(signature), "result_signature_sha256": signature_hash})
                print(f"{name}/{size}: median={median:.2f}s, {input_events / median:.0f} events/s", flush=True)
        finally:
            spark.stop()

    baseline = {row["size"]: row for row in rows if row["config"] == "baseline"}
    for row in rows:
        base = baseline.get(row["size"])
        row["speedup_vs_baseline"] = round(base["median_seconds"] / row["median_seconds"], 3) if base else None
        row["same_result_as_baseline"] = bool(base and row["result_signature_sha256"] == base["result_signature_sha256"])
    report = {"machine": machine, "repetitions": args.reps, "query": "tracking JOIN parcel JOIN hub; count by day, region, service, status",
              "rows": rows, "limitations": "Local Parquet benchmark; benchmark the same query/configs and do not infer multi-node performance."}
    (args.out / "benchmark_batch.json").write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    lines = ["# Batch benchmark", "", f"Query: `{report['query']}`", f"Máy: `{machine}`", "",
             "| Scale | Cấu hình | Init (s) | Runs (s) | Median (s) | Events/s | Input MB | Files | Partitions | Speedup | Cùng kết quả |",
             "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|"]
    for row in rows:
        lines.append(f"| {row['size']} | {row['config']} | {row['init_seconds']} | {', '.join(map(str, row['runs_seconds']))} | {row['median_seconds']} | "
                     f"{row['records_per_second']} | {row['input_mb']} | {row['input_files']} | {row['tracking_partitions']} | "
                     f"{row['speedup_vs_baseline']}x | {row['same_result_as_baseline']} |")
    lines += ["", "Thời gian khởi tạo Spark được loại khỏi thời gian truy vấn. Phép đo dùng local Parquet; cần chạy lại trên HDFS để làm minh chứng cho kiến trúc triển khai."]
    (args.out / "benchmark_batch.md").write_text("\n".join(lines), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
