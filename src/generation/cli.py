from __future__ import annotations

import argparse
import hashlib
import json
import time
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from .congestion import congestion_backlog_from_counts
from .hubs import generate_hubs
from .parcels import generate_parcels
from .rules import ALLOWED_TRANSITIONS
from .tracking import generate_tracking_events

SCALE_COUNTS = {"S": (60_000, 500_000), "M": (300_000, 2_500_000), "L": (600_000, 5_000_000)}


def _allocate_exact(total: int, weights: np.ndarray) -> np.ndarray:
    """Allocate an integer total proportionally, with no lost remainder."""
    if total < 0 or np.any(weights < 0) or weights.sum() <= 0:
        raise ValueError("Allocation requires a nonnegative total and positive weights")
    cumulative = np.cumsum(weights, dtype=np.int64)
    boundaries = np.rint(cumulative / cumulative[-1] * total).astype(np.int64)
    return np.diff(np.concatenate(([0], boundaries)))


def _batch_slices(n_rows: int, batch_size: int) -> list[tuple[int, int]]:
    return [(start, min(start + batch_size, n_rows)) for start in range(0, n_rows, batch_size)]


def _batch_rng(seed: int, batch_index: int) -> np.random.Generator:
    return np.random.default_rng(np.random.SeedSequence([seed, 1, batch_index]))


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _run(args: argparse.Namespace) -> None:
    scale_parcels, scale_events = SCALE_COUNTS[args.scale]
    args.parcels = args.parcels if args.parcels is not None else scale_parcels
    args.events = args.events if args.events is not None else scale_events
    for count_name in ("parcels", "events", "hubs", "days", "batch_size", "row_group_size"):
        if getattr(args, count_name) < 1:
            raise ValueError(f"--{count_name.replace('_', '-')} must be >= 1")
    if args.hubs < 2:
        raise ValueError("--hubs must be >= 2 so each parcel can have distinct origin and destination hubs")
    for rate_name in ("sla_late_rate", "duplicate_rate", "late_event_rate", "invalid_transition_rate"):
        rate_value = getattr(args, rate_name)
        if not 0 <= rate_value <= 1:
            raise ValueError(f"--{rate_name.replace('_', '-')} must be between 0 and 1")

    n_duplicates = int(round(args.events * args.duplicate_rate))
    n_base_events = args.events - n_duplicates
    if not 5 * args.parcels <= n_base_events <= 10 * args.parcels:
        raise ValueError(
            "Base tracking rows after duplicate copies must be between 5 and 10 per parcel; "
            "adjust --events, --parcels, or --duplicate-rate."
        )

    rng = np.random.default_rng(args.seed)
    start_ts = pd.Timestamp(args.start_time)
    if start_ts.tzinfo is None:
        start_ts = start_ts.tz_localize("Asia/Ho_Chi_Minh")
    if args.end_time:
        end_ts = pd.Timestamp(args.end_time)
        if end_ts.tzinfo is None:
            end_ts = end_ts.tz_localize(start_ts.tzinfo)
        if end_ts <= start_ts:
            raise ValueError("--end-time must be later than --start-time")
        duration_seconds = int((end_ts - start_ts).total_seconds())
        n_days = int(np.ceil(duration_seconds / 86400))
    else:
        duration_seconds = int(args.days * 86400)
        end_ts = start_ts + pd.Timedelta(seconds=duration_seconds)
        n_days = args.days

    t_start = time.perf_counter()
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    df_hub = generate_hubs(args.hubs, rng)
    hub_path = out_dir / "hub.parquet"
    parcel_path = out_dir / "parcel.parquet"
    tracking_path = out_dir / "tracking.parquet"
    truth_path = out_dir / "ground_truth.csv"
    manifest_path = out_dir / "generation_manifest.json"
    write_options = {"compression": "zstd", "row_group_size": args.row_group_size}
    pq.write_table(pa.Table.from_pandas(df_hub, preserve_index=False), hub_path, **write_options)
    hub_capacities = df_hub["capacity_per_hour"].to_numpy()

    # Parcel-level arrays are small relative to the event table; tracking data is streamed.
    df_parcel, created_sec, sla_sec, origin_idx, dest_idx = generate_parcels(
        args.parcels, args.hubs, start_ts, duration_seconds, rng
    )
    parcel_writer = None
    for start, end in _batch_slices(args.parcels, args.batch_size):
        table = pa.Table.from_pandas(df_parcel.iloc[start:end], preserve_index=False)
        if parcel_writer is None:
            parcel_writer = pq.ParquetWriter(parcel_path, table.schema, compression="zstd")
        parcel_writer.write_table(table, row_group_size=args.row_group_size)
        del table
    if parcel_writer is not None:
        parcel_writer.close()
    del df_parcel

    batches = _batch_slices(args.parcels, args.batch_size)
    parcel_batch_sizes = np.asarray([end - start for start, end in batches], dtype=np.int64)
    base_counts = _allocate_exact(n_base_events, parcel_batch_sizes)
    duplicate_counts = _allocate_exact(n_duplicates, parcel_batch_sizes)
    target_counts = base_counts + duplicate_counts
    pair_counts = base_counts - parcel_batch_sizes
    invalid_total = int(round((n_base_events - args.parcels) * args.invalid_transition_rate))
    invalid_counts = _allocate_exact(invalid_total, pair_counts)
    late_event_total = int(round(args.events * args.late_event_rate))
    late_event_counts = _allocate_exact(late_event_total, target_counts)

    terminal_status = rng.choice([4, 5, 6], size=args.parcels, p=[0.90, 0.05, 0.05]).astype(np.int8)
    delivered_indices = np.flatnonzero(terminal_status == 4)
    sla_late_total = int(round(len(delivered_indices) * args.sla_late_rate))
    sla_late_parcel = np.zeros(args.parcels, dtype=bool)
    sla_late_parcel[rng.choice(delivered_indices, size=sla_late_total, replace=False)] = True

    # Pass one gathers global hub/hour arrivals so congestion is not reset at batch boundaries.
    t_generation_start = time.perf_counter()
    congestion_counts = None
    for batch_index, (start, end) in enumerate(batches):
        _, _, _, batch_counts = generate_tracking_events(
            end - start,
            int(target_counts[batch_index]),
            args.hubs,
            start_ts,
            created_sec[start:end],
            sla_sec[start:end],
            origin_idx[start:end],
            dest_idx[start:end],
            hub_capacities,
            _batch_rng(args.seed, batch_index),
            duplicate_rate=args.duplicate_rate,
            late_event_rate=args.late_event_rate,
            invalid_transition_rate=args.invalid_transition_rate,
            sla_late_rate=args.sla_late_rate,
            duplicate_count=int(duplicate_counts[batch_index]),
            terminal_status_per_parcel=terminal_status[start:end],
            sla_late_mask=sla_late_parcel[start:end],
            collect_congestion_counts=True,
        )
        if congestion_counts is None:
            congestion_counts = batch_counts
        elif batch_counts.shape[1] > congestion_counts.shape[1]:
            congestion_counts = np.pad(congestion_counts, ((0, 0), (0, batch_counts.shape[1] - congestion_counts.shape[1])))
            congestion_counts += np.pad(batch_counts, ((0, 0), (0, congestion_counts.shape[1] - batch_counts.shape[1])))
        else:
            congestion_counts[:, :batch_counts.shape[1]] += batch_counts
        del batch_counts

    backlog_hours = congestion_backlog_from_counts(congestion_counts, hub_capacities)
    del congestion_counts

    # Pass two regenerates each batch, applies shared congestion, and writes it immediately.
    tracking_writer = None
    truth_header = True
    aggregate = {
        "total_events": 0,
        "base_events": 0,
        "duplicate_events": 0,
        "late_ingest_events": 0,
        "invalid_transition_events": 0,
        "invalid_transition_rate_denominator_after_dedup": 0,
        "late_sla_parcels": 0,
        "delivered_parcels": 0,
        "failed_parcels": 0,
        "failed_attempt_parcels": 0,
        "returned_after_failed_parcels": 0,
        "returned_parcels": 0,
        "max_congestion_delay_sec": 0,
        "congested_events_count": 0,
    }
    event_offset = 0
    for batch_index, (start, end) in enumerate(batches):
        tracking_batch, stats, truth_batch, _ = generate_tracking_events(
            end - start,
            int(target_counts[batch_index]),
            args.hubs,
            start_ts,
            created_sec[start:end],
            sla_sec[start:end],
            origin_idx[start:end],
            dest_idx[start:end],
            hub_capacities,
            _batch_rng(args.seed, batch_index),
            duplicate_rate=args.duplicate_rate,
            late_event_rate=args.late_event_rate,
            invalid_transition_rate=args.invalid_transition_rate,
            sla_late_rate=args.sla_late_rate,
            duplicate_count=int(duplicate_counts[batch_index]),
            late_event_count=int(late_event_counts[batch_index]),
            invalid_transition_count=int(invalid_counts[batch_index]),
            terminal_status_per_parcel=terminal_status[start:end],
            sla_late_mask=sla_late_parcel[start:end],
            parcel_id_start=start,
            event_id_start=event_offset,
            congestion_backlog_hours=backlog_hours,
        )
        table = pa.Table.from_pandas(tracking_batch, preserve_index=False)
        if tracking_writer is None:
            tracking_writer = pq.ParquetWriter(tracking_path, table.schema, compression="zstd")
        tracking_writer.write_table(table, row_group_size=args.row_group_size)
        if not truth_batch.empty:
            truth_batch.to_csv(truth_path, index=False, mode="w" if truth_header else "a", header=truth_header)
            truth_header = False
        for key, value in stats.items():
            if key == "max_congestion_delay_sec":
                aggregate[key] = max(aggregate[key], value)
            else:
                aggregate[key] += value
        event_offset += int(target_counts[batch_index])
        del table, tracking_batch, truth_batch, stats
    if tracking_writer is not None:
        tracking_writer.close()
    if truth_header:
        pd.DataFrame(columns=[
            "event_id", "parcel_id", "source_event_id", "is_duplicate_copy",
            "is_injected_invalid_transition", "is_injected_late_event",
            "is_sla_late_delivered_parcel",
        ]).to_csv(truth_path, index=False)

    t_generation = time.perf_counter() - t_generation_start
    aggregate["generation_passes"] = 2
    aggregate["batch_size_parcels"] = args.batch_size

    def file_metadata(path: Path) -> dict:
        return {"bytes": path.stat().st_size, "sha256": _sha256(path)}

    manifest = {
        "project": "PROJECT_16",
        "scale": args.scale,
        "generated_at": datetime.now().astimezone().isoformat(),
        "seed": args.seed,
        "counts": {"hub": args.hubs, "parcel": args.parcels, "tracking": args.events},
        "generation_rules": {
            "start_time": start_ts.isoformat(),
            "end_time_exclusive": end_ts.isoformat(),
            "date_range_days": n_days,
            "sla_late_rate_on_delivered": args.sla_late_rate,
            "duplicate_natural_key_rate_on_tracking_rows": args.duplicate_rate,
            "late_event_rate_on_tracking_rows_over_5_minutes": args.late_event_rate,
            "invalid_transition_pair_rate_after_natural_key_dedup": args.invalid_transition_rate,
            "allowed_transitions": ALLOWED_TRANSITIONS,
            "timestamps": "Stored as UTC-aware timestamps; convert to Asia/Ho_Chi_Minh for display.",
            "generation_mode": "Two-pass batched generation; global hub/hour congestion; exact global anomaly quotas.",
            "batch_size_parcels": args.batch_size,
        },
        "ground_truth_file": truth_path.name,
        "ground_truth_encoding": "Sparse event labels: omitted event_ids have all injected-label flags false.",
        "stats": aggregate,
        "files": {path.name: file_metadata(path) for path in (hub_path, parcel_path, tracking_path, truth_path)},
    }
    with manifest_path.open("w", encoding="utf-8") as file:
        json.dump(manifest, file, ensure_ascii=False, indent=2)

    elapsed = time.perf_counter() - t_start
    print(f"Generated {args.events:,} events, {args.parcels:,} parcels, {args.hubs} hubs")
    print(f"Generation passes: 2 | Batch size: {args.batch_size:,} parcels")
    print(f"Generation passes time: {t_generation:.2f}s | Total w/ I/O: {elapsed:.2f}s")
    print("Stats:", json.dumps(aggregate, ensure_ascii=False))
    print(f"Output: {out_dir.resolve()}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Simulate logistics tracking data in bounded batches")
    parser.add_argument("--scale", choices=["S", "M", "L"], default="L", help="S/M/L = 10%%/50%%/100%%")
    parser.add_argument("--parcels", type=int, default=None, help="Override the parcel count implied by --scale")
    parser.add_argument("--events", type=int, default=None, help="Override the event count implied by --scale")
    parser.add_argument("--hubs", type=int, default=100)
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--start-time", default="2026-11-10T00:00:00+07:00")
    parser.add_argument("--end-time", default=None, help="Optional exclusive end timestamp; overrides --days.")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--sla-late-rate", type=float, default=0.08)
    parser.add_argument("--duplicate-rate", type=float, default=0.01)
    parser.add_argument("--late-event-rate", type=float, default=0.02)
    parser.add_argument("--invalid-transition-rate", type=float, default=0.005)
    parser.add_argument("--batch-size", type=int, default=25_000, help="Parcels processed per tracking batch.")
    parser.add_argument("--row-group-size", type=int, default=250_000)
    parser.add_argument("--out-dir", type=str, default="data")
    args = parser.parse_args()

    try:
        _run(args)
    except ValueError as error:
        parser.error(str(error))

if __name__ == "__main__":
    main()
