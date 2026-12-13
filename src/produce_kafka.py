#!/usr/bin/env python3
"""Replay tracking.parquet rows to Kafka without loading the full table into RAM."""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

import pyarrow.parquet as pq
from kafka import KafkaProducer


def main() -> int:
    parser = argparse.ArgumentParser(description="Replay tracking events to Kafka in bounded batches")
    parser.add_argument("--input", type=Path, default=Path("data/tracking.parquet"))
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="tracking-events")
    parser.add_argument("--rate", type=float, default=200, help="Events/second; 0 means unthrottled")
    parser.add_argument("--max-events", type=int, default=0, help="0 sends all events")
    parser.add_argument("--batch-size", type=int, default=1000)
    parser.add_argument("--metrics-output", type=Path, default=None, help="Optional JSON progress file for benchmark monitoring")
    args = parser.parse_args()
    if args.rate < 0 or args.batch_size < 1 or args.max_events < 0:
        parser.error("rate/max-events must be nonnegative and batch-size must be positive")
    if not args.input.is_file():
        parser.error(f"Input Parquet not found: {args.input}")

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        acks="all",
        retries=10,
        key_serializer=lambda value: value.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value, default=str, separators=(",", ":")).encode("utf-8"),
    )
    sent = 0
    start = time.monotonic()
    interval = 1.0 / args.rate if args.rate else 0
    next_emit = start
    parquet = pq.ParquetFile(args.input)

    def write_progress() -> None:
        if args.metrics_output is None:
            return
        args.metrics_output.parent.mkdir(parents=True, exist_ok=True)
        temporary = args.metrics_output.with_suffix(args.metrics_output.suffix + ".tmp")
        temporary.write_text(json.dumps({"sent": sent, "elapsed_seconds": round(time.monotonic() - start, 3)}), encoding="utf-8")
        temporary.replace(args.metrics_output)

    try:
        for batch in parquet.iter_batches(batch_size=args.batch_size):
            for row in batch.to_pylist():
                producer.send(args.topic, key=row["event_id"], value=row)
                sent += 1
                if interval:
                    next_emit += interval
                    delay = next_emit - time.monotonic()
                    if delay > 0:
                        time.sleep(delay)
                if sent % args.batch_size == 0:
                    producer.flush()
                    write_progress()
                    print(f"Sent {sent:,} events", flush=True)
                if args.max_events and sent >= args.max_events:
                    break
            if args.max_events and sent >= args.max_events:
                break
        producer.flush()
        write_progress()
    finally:
        producer.close()
    elapsed = time.monotonic() - start
    print(json.dumps({"sent": sent, "elapsed_seconds": round(elapsed, 3), "events_per_second": round(sent / elapsed, 2) if elapsed else 0}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
