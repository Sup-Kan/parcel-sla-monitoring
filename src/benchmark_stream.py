"""Measure Kafka Structured Streaming throughput, backlog, late routing and batch latency."""

from __future__ import annotations

import argparse
import json
import math
import statistics
import subprocess
import sys
import time
import uuid
from pathlib import Path

from pyspark.sql import functions as F

from storage.hadoop import exists
from storage.spark import create_spark
from streaming.kafka_f01 import EVENT_SCHEMA


def _offsets_for_topic(offset_json: str | None, topic: str) -> dict[int, int]:
    if not offset_json:
        return {}
    values = json.loads(offset_json).get(topic, {})
    return {int(partition): int(offset) for partition, offset in values.items()}


def _caught_up(progress: dict, topic: str, targets: dict[int, int]) -> bool:
    if not targets:
        return False
    sources = progress.get("sources", [])
    if not sources:
        return False
    current = _offsets_for_topic(sources[0].get("endOffset"), topic)
    return all(current.get(partition, -1) >= end for partition, end in targets.items())


def _percentile(values: list[float], q: float) -> float | None:
    if not values:
        return None
    values.sort()
    position = (len(values) - 1) * q
    lower = math.floor(position)
    upper = math.ceil(position)
    return round(values[lower] + (values[upper] - values[lower]) * (position - lower), 3)


def run_rate(spark, args, rate: float, run_id: str, producer_script: Path) -> dict:
    from kafka import KafkaAdminClient, KafkaConsumer, TopicPartition
    from kafka.admin import NewTopic

    admin = KafkaAdminClient(bootstrap_servers=args.bootstrap_servers, client_id=f"p16-bench-{run_id}")
    consumer = None
    clean_query = late_query = None
    producer = None
    topic = f"p16-bench-{run_id}"
    output = f"{args.output.rstrip('/')}/{run_id}"
    checkpoint = f"{args.checkpoint.rstrip('/')}/{run_id}"
    metrics_path = args.out / f"producer_{run_id}.json"
    producer_log = args.out / f"producer_{run_id}.log"
    args.out.mkdir(parents=True, exist_ok=True)
    try:
        admin.create_topics([NewTopic(name=topic, num_partitions=args.partitions, replication_factor=1)])
        consumer = KafkaConsumer(bootstrap_servers=args.bootstrap_servers, enable_auto_commit=False)
        deadline = time.monotonic() + 30
        partitions = None
        while time.monotonic() < deadline and not partitions:
            partitions = consumer.partitions_for_topic(topic)
            if not partitions:
                time.sleep(0.5)
        if not partitions:
            raise TimeoutError(f"Kafka topic {topic} partitions did not become available")
        topic_partitions = [TopicPartition(topic, p) for p in sorted(partitions)]
        consumer.assign(topic_partitions)

        source = (spark.readStream.format("kafka")
                  .option("kafka.bootstrap.servers", args.bootstrap_servers)
                  .option("subscribe", topic).option("startingOffsets", "earliest")
                  .option("failOnDataLoss", "false").load())
        events = (source.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"))
                  .select("e.*")
                  .filter(F.col("event_id").isNotNull() & F.col("event_time").isNotNull()))
        clean = events.withWatermark("event_time", f"{args.lateness_minutes} minutes").dropDuplicates(["event_id"])
        late = events.filter(F.col("ingest_time") > F.col("event_time") + F.expr(f"INTERVAL {args.lateness_minutes} MINUTES"))
        clean_query = (clean.writeStream.format("parquet").outputMode("append")
                       .option("path", f"{output}/clean")
                       .option("checkpointLocation", f"{checkpoint}/clean")
                       .trigger(processingTime=f"{args.trigger_seconds} seconds").start())
        late_query = (late.writeStream.format("parquet").outputMode("append")
                      .option("path", f"{output}/late_events")
                      .option("checkpointLocation", f"{checkpoint}/late")
                      .trigger(processingTime=f"{args.trigger_seconds} seconds").start())

        producer_cmd = [sys.executable, str(producer_script), "--input", str(args.input),
                        "--bootstrap-servers", args.bootstrap_servers, "--topic", topic,
                        "--rate", str(rate), "--max-events", str(args.events),
                        "--metrics-output", str(metrics_path)]
        producer_started = time.monotonic()
        with producer_log.open("wb") as log_file:
            producer = subprocess.Popen(producer_cmd, stdout=log_file, stderr=subprocess.STDOUT)
            started = time.monotonic()
            backlog_samples = []
            consumed_so_far = 0
            targets: dict[int, int] = {}
            while time.monotonic() - started < args.timeout_seconds:
                if producer.poll() is not None and producer.returncode != 0:
                    raise RuntimeError(f"Kafka producer failed; see {producer_log}")
                latest = clean_query.lastProgress
                progress = latest if isinstance(latest, dict) else (latest or {})
                consumed_so_far = sum(int(p.get("numInputRows", 0)) for p in clean_query.recentProgress)
                if metrics_path.exists():
                    emitted = json.loads(metrics_path.read_text(encoding="utf-8"))["sent"]
                else:
                    elapsed = time.monotonic() - producer_started
                    emitted = min(args.events, int(elapsed * rate))
                backlog_samples.append(max(0, emitted - consumed_so_far))
                if producer.poll() is not None:
                    targets = {tp.partition: offset for tp, offset in consumer.end_offsets(topic_partitions).items()}
                    if _caught_up(progress, topic, targets):
                        break
                time.sleep(1)
            else:
                raise TimeoutError(f"Streaming did not catch up within {args.timeout_seconds}s at rate {rate}")
        elapsed = time.monotonic() - started
        if producer is not None:
            producer.wait(timeout=10)
        clean_query.stop()
        late_query.stop()

        progress_rows = list(clean_query.recentProgress)
        consumed = sum(int(p.get("numInputRows", 0)) for p in progress_rows)
        trigger_s = [float(p.get("durationMs", {}).get("triggerExecution", 0)) / 1000 for p in progress_rows]
        dropped = sum(int(op.get("numRowsDroppedByWatermark", 0))
                      for p in progress_rows for op in p.get("stateOperators", []))
        late_path = f"{output}/late_events"
        late_count = spark.read.parquet(late_path).count() if exists(spark, late_path) else 0
        delivered_progress = json.loads(metrics_path.read_text(encoding="utf-8")) if metrics_path.exists() else {"sent": args.events}
        return {
            "target_rate_events_per_s": rate,
            "events_emitted": int(delivered_progress["sent"]),
            "events_read_by_spark": consumed,
            "throughput_events_per_s": round(consumed / elapsed, 2) if elapsed else 0,
            "elapsed_seconds": round(elapsed, 2),
            "microbatch_latency_p95_s": _percentile(trigger_s, 0.95),
            "microbatch_latency_max_s": round(max(trigger_s), 3) if trigger_s else None,
            "backlog_rows_max": max(backlog_samples, default=0),
            "backlog_rows_mean": round(statistics.mean(backlog_samples), 2) if backlog_samples else 0,
            "late_events_routed": int(late_count),
            "dropped_by_watermark": dropped,
            "batch_count": len(progress_rows),
            "output": output,
            "checkpoint": checkpoint,
        }
    finally:
        for query in (clean_query, late_query):
            if query is not None and query.isActive:
                query.stop()
        if producer is not None and producer.poll() is None:
            producer.terminate()
            producer.wait(timeout=10)
        if consumer is not None:
            consumer.close()
        try:
            admin.delete_topics([topic])
        except Exception:
            pass
        admin.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True, help="Raw tracking.parquet file")
    parser.add_argument("--out", type=Path, default=Path("benchmark_stream_out"))
    parser.add_argument("--output", default="hdfs://localhost:9000/project16/benchmark_stream/output")
    parser.add_argument("--checkpoint", default="hdfs://localhost:9000/project16/benchmark_stream/checkpoints")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--events", type=int, default=50_000)
    parser.add_argument("--rates", type=float, nargs="+", default=[200, 1000])
    parser.add_argument("--partitions", type=int, default=4)
    parser.add_argument("--lateness-minutes", type=int, default=5)
    parser.add_argument("--trigger-seconds", type=int, default=2)
    parser.add_argument("--timeout-seconds", type=int, default=900)
    args = parser.parse_args()
    if args.events < 1 or args.partitions < 1 or any(rate <= 0 for rate in args.rates):
        parser.error("events/partitions/rates must be positive")
    args.out.mkdir(parents=True, exist_ok=True)
    spark = create_spark("PROJECT_16_Stream_Benchmark", kafka=True)
    spark.sparkContext.setLogLevel("WARN")
    master = spark.sparkContext.master
    spark_version = spark.version
    started = time.perf_counter()
    results = []
    try:
        for index, rate in enumerate(args.rates):
            run_id = f"rate{int(rate)}_{index}_{uuid.uuid4().hex[:8]}"
            results.append(run_rate(spark, args, rate, run_id, Path(__file__).with_name("produce_kafka.py")))
            print(json.dumps(results[-1], ensure_ascii=False), flush=True)
    finally:
        spark.stop()
    report = {"spark_version": spark_version, "spark_master": master,
              "spark_session_start_seconds": round(time.perf_counter() - started, 2),
              "events_per_run": args.events, "results": results}
    (args.out / "benchmark_stream.json").write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    lines = ["# Structured Streaming benchmark", "", f"Spark: {report['spark_version']} ({report['spark_master']}); events per rate: {args.events:,}", "",
             "| Target events/s | Spark input rows | Throughput rows/s | Microbatch p95 (s) | Backlog max / mean | Late routed | Watermark dropped | Batches |",
             "|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for row in results:
        lines.append(f"| {row['target_rate_events_per_s']} | {row['events_read_by_spark']} | {row['throughput_events_per_s']} | "
                     f"{row['microbatch_latency_p95_s']} | {row['backlog_rows_max']} / {row['backlog_rows_mean']} | "
                     f"{row['late_events_routed']} | {row['dropped_by_watermark']} | {row['batch_count']} |")
    lines += ["", "Độ trễ p95 là p95 thời gian xử lý micro-batch theo Spark progress (triggerExecution), không phải end-to-end network latency.",
              "Backlog là ước lượng từ số event đã phát trừ số event Spark đã đọc tại từng lần lấy mẫu."]
    (args.out / "benchmark_stream.md").write_text("\n".join(lines), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
