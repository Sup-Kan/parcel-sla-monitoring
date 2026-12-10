#!/usr/bin/env python3
"""
High-throughput Logistics Tracking Data Simulator (Scale L)
Generates:
  - 100 hubs (hub.parquet)
  - 600,000 parcels over 30 days (parcel.parquet)
  - 5,000,000 tracking events (tracking.parquet)

Rules & Anomalies:
  - Valid state machine: CREATED -> PICKED -> IN_TRANSIT (1..N hubs) -> OUT_FOR_DELIVERY -> DELIVERED
  - Branch: OUT_FOR_DELIVERY -> FAILED -> (OUT_FOR_DELIVERY -> DELIVERED | RETURNED)
  - 5 to 10 events per parcel
  - Service types & SLA: EXPRESS (24h), STANDARD (48h), ECONOMY (72h)
  - Peak-hour hub congestion: hourly arrivals > capacity_per_hour create backlog delay
  - 8.0% SLA late deliveries (event_time > promised_time)
  - 1.0% duplicate events
  - 2.0% late-arriving events (ingest_time >> event_time)
  - 0.5% invalid state transitions
"""

import argparse
import time
import zipfile
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


def generate_hubs(n_hubs: int, rng: np.random.Generator) -> pd.DataFrame:
    regions = ["NORTH", "CENTRAL", "SOUTH", "HIGHLAND", "MEKONG"]
    region_probs = [0.30, 0.18, 0.34, 0.08, 0.10]

    hub_ids = [f"HUB_{i:03d}" for i in range(1, n_hubs + 1)]
    hub_regions = rng.choice(regions, size=n_hubs, p=region_probs)

    # 15% mega hubs (high capacity), 35% regional hubs, 50% local hubs
    # Calibrated to ~4,300 hub-events/hr average (~9,500/hr at peak) so peak hours trigger backlog
    tiers = rng.choice([0, 1, 2], size=n_hubs, p=[0.15, 0.35, 0.50])
    capacities = np.where(
        tiers == 0,
        rng.integers(110, 180, size=n_hubs),
        np.where(
            tiers == 1,
            rng.integers(65, 110, size=n_hubs),
            rng.integers(35, 65, size=n_hubs),
        ),
    )

    return pd.DataFrame(
        {
            "hub_id": hub_ids,
            "region": hub_regions,
            "capacity_per_hour": capacities.astype(np.int32),
        }
    )


def generate_parcels(
    n_parcels: int,
    n_hubs: int,
    start_ts: pd.Timestamp,
    n_days: int,
    rng: np.random.Generator,
) -> tuple[pd.DataFrame, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    # Diurnal hourly weights: strong peak at 09-12 and 18-22
    hour_weights = np.array(
        [
            0.010, 0.008, 0.006, 0.005, 0.006, 0.012,  # 00-05
            0.022, 0.038, 0.055, 0.072, 0.078, 0.070,  # 06-11 (morning peak)
            0.052, 0.048, 0.050, 0.054, 0.058, 0.064,  # 12-17
            0.076, 0.088, 0.092, 0.072, 0.042, 0.022,  # 18-23 (evening peak)
        ],
        dtype=np.float64,
    )
    hour_weights /= hour_weights.sum()

    days = rng.integers(0, n_days, size=n_parcels)
    hours = rng.choice(24, size=n_parcels, p=hour_weights)
    secs_in_hour = rng.integers(0, 3600, size=n_parcels)

    created_sec = (days * 86400 + hours * 3600 + secs_in_hour).astype(np.int64)
    created_sec.sort()

    service_types_arr = np.array(["EXPRESS", "STANDARD", "ECONOMY"])
    sla_hours_map = np.array([24, 48, 72], dtype=np.int64)
    svc_idx = rng.choice(3, size=n_parcels, p=[0.25, 0.55, 0.20])
    service_types = service_types_arr[svc_idx]
    sla_sec = sla_hours_map[svc_idx] * 3600
    promised_sec = created_sec + sla_sec

    origin_idx = rng.integers(0, n_hubs, size=n_parcels)
    dest_offset = rng.integers(1, n_hubs, size=n_parcels)
    dest_idx = (origin_idx + dest_offset) % n_hubs

    # Lognormal parcel weights between 0.1 kg and 30.0 kg
    weights = np.round(np.clip(rng.lognormal(mean=0.4, sigma=0.8, size=n_parcels), 0.1, 30.0), 2)

    base_epoch = int(start_ts.timestamp())
    created_dt = pd.to_datetime(base_epoch + created_sec, unit="s", utc=True).tz_convert("Asia/Ho_Chi_Minh")
    promised_dt = pd.to_datetime(base_epoch + promised_sec, unit="s", utc=True).tz_convert("Asia/Ho_Chi_Minh")

    parcel_ids = [f"PRC_{i:07d}" for i in range(1, n_parcels + 1)]
    hub_id_arr = np.array([f"HUB_{i:03d}" for i in range(1, n_hubs + 1)])

    df_parcel = pd.DataFrame(
        {
            "parcel_id": parcel_ids,
            "created_time": created_dt,
            "promised_time": promised_dt,
            "origin_hub": hub_id_arr[origin_idx],
            "dest_hub": hub_id_arr[dest_idx],
            "service_type": service_types,
            "weight_kg": weights,
        }
    )

    return df_parcel, created_sec, sla_sec, origin_idx, dest_idx


def simulate_hub_congestion(
    hub_indices: np.ndarray,
    arrival_hours: np.ndarray,
    capacities: np.ndarray,
) -> np.ndarray:
    """
    Hourly queue backlog simulation per hub.
    When arrivals in (hub, hour) exceed capacity_per_hour, excess parcels
    spill over into subsequent hours, adding queue delay (in seconds).
    """
    n_hubs = len(capacities)
    max_hour = int(arrival_hours.max()) + 48
    counts = np.zeros((n_hubs, max_hour + 1), dtype=np.int32)
    np.add.at(counts, (hub_indices, np.clip(arrival_hours, 0, max_hour)), 1)

    backlog_hours = np.zeros((n_hubs, max_hour + 1), dtype=np.float32)
    for h in range(n_hubs):
        cap = float(capacities[h])
        q = 0.0
        row = counts[h]
        for t in range(max_hour + 1):
            q = max(0.0, q + row[t] - cap)
            backlog_hours[h, t] = q / cap

    delays_sec = backlog_hours[hub_indices, np.clip(arrival_hours, 0, max_hour)] * 3600.0
    return delays_sec.astype(np.int64)


def generate_tracking_events(
    n_parcels: int,
    target_events: int,
    n_hubs: int,
    start_ts: pd.Timestamp,
    created_sec: np.ndarray,
    sla_sec: np.ndarray,
    origin_idx: np.ndarray,
    dest_idx: np.ndarray,
    hub_capacities: np.ndarray,
    rng: np.random.Generator,
) -> tuple[pd.DataFrame, dict]:
    n_dups = int(round(target_events * 0.01))
    n_base_events = target_events - n_dups  # 4,950,000 base events

    is_failed = rng.random(n_parcels) < 0.10

    k_hops = np.where(
        is_failed,
        rng.choice([1, 2, 3, 4, 5], size=n_parcels, p=[0.10, 0.25, 0.35, 0.20, 0.10]),
        rng.choice([2, 3, 4, 5, 6], size=n_parcels, p=[0.08, 0.22, 0.35, 0.25, 0.10]),
    )
    events_per_parcel = np.where(is_failed, k_hops + 5, k_hops + 4)

    diff = int(n_base_events - events_per_parcel.sum())
    if diff > 0:
        candidates = np.where(events_per_parcel < 10)[0]
        chosen = rng.choice(candidates, size=diff, replace=False)
        k_hops[chosen] += 1
        events_per_parcel[chosen] += 1
    elif diff < 0:
        candidates = np.where(events_per_parcel > 5)[0]
        chosen = rng.choice(candidates, size=-diff, replace=False)
        k_hops[chosen] -= 1
        events_per_parcel[chosen] -= 1

    assert events_per_parcel.sum() == n_base_events

    parcel_idx_arr = np.repeat(np.arange(n_parcels, dtype=np.int32), events_per_parcel)

    cum = np.cumsum(events_per_parcel)
    starts = np.empty_like(cum)
    starts[0] = 0
    starts[1:] = cum[:-1]
    step_idx = np.arange(n_base_events, dtype=np.int32) - np.repeat(starts, events_per_parcel)
    total_steps = np.repeat(events_per_parcel, events_per_parcel)
    parcel_failed = np.repeat(is_failed, events_per_parcel)

    status_code = np.full(n_base_events, 2, dtype=np.int8)
    status_code[step_idx == 0] = 0
    status_code[step_idx == 1] = 1

    normal_mask = ~parcel_failed
    status_code[normal_mask & (step_idx == total_steps - 2)] = 3
    status_code[normal_mask & (step_idx == total_steps - 1)] = 4

    failed_mask = parcel_failed
    status_code[failed_mask & (step_idx == total_steps - 3)] = 3
    status_code[failed_mask & (step_idx == total_steps - 2)] = 5
    status_code[failed_mask & (step_idx == total_steps - 1)] = 6

    hub_idx_arr = rng.integers(0, n_hubs, size=n_base_events, dtype=np.int16)
    p_origin = np.repeat(origin_idx, events_per_parcel)
    p_dest = np.repeat(dest_idx, events_per_parcel)

    hub_idx_arr[status_code <= 1] = p_origin[status_code <= 1]
    hub_idx_arr[(status_code >= 3) & (status_code <= 5)] = p_dest[(status_code >= 3) & (status_code <= 5)]
    hub_idx_arr[status_code == 6] = p_origin[status_code == 6]

    is_late_parcel = rng.random(n_parcels) < 0.08
    completion_ratio = np.where(
        is_late_parcel,
        rng.uniform(1.03, 1.45, size=n_parcels),
        rng.uniform(0.42, 0.94, size=n_parcels),
    )
    total_duration = (sla_sec * completion_ratio).astype(np.int64)

    frac = step_idx.astype(np.float64) / np.maximum(total_steps - 1, 1).astype(np.float64)
    jitter = rng.uniform(-0.03, 0.03, size=n_base_events)
    jitter[step_idx == 0] = 0.0
    jitter[step_idx == total_steps - 1] = 0.0
    frac = np.clip(frac + jitter, 0.0, 1.0)

    p_created = np.repeat(created_sec, events_per_parcel)
    p_dur = np.repeat(total_duration, events_per_parcel)
    event_sec = p_created + (frac * p_dur).astype(np.int64)

    # Apply peak-hour hub congestion delay to PICKED and IN_TRANSIT events
    transit_mask = (status_code == 1) | (status_code == 2)
    arrival_hours = event_sec[transit_mask] // 3600
    congestion_delay = simulate_hub_congestion(
        hub_idx_arr[transit_mask], arrival_hours, hub_capacities
    )
    is_late_ev = np.repeat(is_late_parcel, events_per_parcel)[transit_mask]
    congestion_delay = np.where(is_late_ev, congestion_delay, np.minimum(congestion_delay, 2400))
    event_sec[transit_mask] += congestion_delay

    # Enforce monotonic timestamps per parcel
    for s in range(1, 10):
        m = step_idx == s
        if not np.any(m):
            break
        prev_vals = event_sec[np.where(m)[0] - 1]
        cur_vals = event_sec[m]
        event_sec[m] = np.maximum(cur_vals, prev_vals + rng.integers(60, 300, size=cur_vals.shape[0]))

    # Calibrate exact 8.0% SLA late rate on final events
    p_promised_sec = np.repeat(created_sec + sla_sec, events_per_parcel)
    final_mask = step_idx == (total_steps - 1)
    p_late_mask = np.repeat(is_late_parcel, events_per_parcel)
    clamp_mask = final_mask & (~p_late_mask) & (event_sec > p_promised_sec)
    event_sec[clamp_mask] = p_promised_sec[clamp_mask] - rng.integers(60, 1800, size=clamp_mask.sum())
    boost_mask = final_mask & p_late_mask & (event_sec <= p_promised_sec)
    event_sec[boost_mask] = p_promised_sec[boost_mask] + rng.integers(300, 7200, size=boost_mask.sum())

    # Inject 0.5% invalid state transitions (~25,000 events)
    n_invalid = int(round(target_events * 0.005))
    invalid_idx = rng.choice(n_base_events, size=n_invalid, replace=False)
    illegal_choices = np.array([4, 6, 3, 0], dtype=np.int8)
    new_bad_status = rng.choice(illegal_choices, size=n_invalid)
    same = new_bad_status == status_code[invalid_idx]
    new_bad_status[same] = (new_bad_status[same] + 1) % 7
    status_code[invalid_idx] = new_bad_status

    # Inject 2.0% late-arriving events (~100,000 events): ingest_time lags event_time by 15m..6h
    ingest_lag = rng.integers(1, 15, size=n_base_events, dtype=np.int64)
    n_late_ingest = int(round(target_events * 0.02))
    late_ingest_idx = rng.choice(n_base_events, size=n_late_ingest, replace=False)
    ingest_lag[late_ingest_idx] = rng.integers(900, 21600, size=n_late_ingest, dtype=np.int64)
    ingest_sec = event_sec + ingest_lag

    # Inject 1.0% duplicate events (~50,000 events)
    dup_src_idx = rng.choice(n_base_events, size=n_dups, replace=False)
    all_parcel_idx = np.concatenate([parcel_idx_arr, parcel_idx_arr[dup_src_idx]])
    all_hub_idx = np.concatenate([hub_idx_arr, hub_idx_arr[dup_src_idx]])
    all_event_sec = np.concatenate([event_sec, event_sec[dup_src_idx]])
    all_ingest_sec = np.concatenate(
        [ingest_sec, ingest_sec[dup_src_idx] + rng.integers(5, 120, size=n_dups, dtype=np.int64)]
    )
    all_status_code = np.concatenate([status_code, status_code[dup_src_idx]])

    # Sort all 5,000,000 events by ingest_time
    order = np.argsort(all_ingest_sec, kind="mergesort")
    all_parcel_idx = all_parcel_idx[order]
    all_hub_idx = all_hub_idx[order]
    all_event_sec = all_event_sec[order]
    all_ingest_sec = all_ingest_sec[order]
    all_status_code = all_status_code[order]

    status_labels = np.array(
        ["CREATED", "PICKED", "IN_TRANSIT", "OUT_FOR_DELIVERY", "DELIVERED", "FAILED", "RETURNED"]
    )
    hub_id_arr = np.array([f"HUB_{i:03d}" for i in range(1, n_hubs + 1)])
    parcel_id_arr = np.array([f"PRC_{i:07d}" for i in range(1, n_parcels + 1)])

    base_epoch = int(start_ts.timestamp())
    event_dt = pd.to_datetime(base_epoch + all_event_sec, unit="s", utc=True).tz_convert("Asia/Ho_Chi_Minh")
    ingest_dt = pd.to_datetime(base_epoch + all_ingest_sec, unit="s", utc=True).tz_convert("Asia/Ho_Chi_Minh")

    event_ids = [f"EVT_{i:08d}" for i in range(1, target_events + 1)]

    df_tracking = pd.DataFrame(
        {
            "event_id": event_ids,
            "parcel_id": parcel_id_arr[all_parcel_idx],
            "hub_id": hub_id_arr[all_hub_idx],
            "event_time": event_dt,
            "ingest_time": ingest_dt,
            "status": status_labels[all_status_code],
        }
    )

    stats = {
        "total_events": target_events,
        "base_events": n_base_events,
        "duplicate_events": n_dups,
        "late_ingest_events": n_late_ingest,
        "invalid_transition_events": n_invalid,
        "late_sla_parcels": int(is_late_parcel.sum()),
        "failed_parcels": int(is_failed.sum()),
        "max_congestion_delay_sec": int(congestion_delay.max()),
        "congested_events_count": int((congestion_delay > 0).sum()),
    }
    return df_tracking, stats


def main():
    parser = argparse.ArgumentParser(description="Simulate Scale-L Logistics Tracking Data")
    parser.add_argument("--parcels", type=int, default=600_000)
    parser.add_argument("--events", type=int, default=5_000_000)
    parser.add_argument("--hubs", type=int, default=100)
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument(
        "--out-dir",
        type=str,
        default="artifacts/file_generation/ttl=63d/intermediate/sim_data",
    )
    parser.add_argument(
        "--zip-out",
        type=str,
        default="artifacts/file_generation/ttl=63d/output/logistics_sim_scale_L.zip",
    )
    args = parser.parse_args()

    t0 = time.perf_counter()
    rng = np.random.default_rng(args.seed)
    start_ts = pd.Timestamp("2026-11-10 00:00:00", tz="Asia/Ho_Chi_Minh")

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    df_hub = generate_hubs(args.hubs, rng)
    df_parcel, created_sec, sla_sec, origin_idx, dest_idx = generate_parcels(
        args.parcels, args.hubs, start_ts, args.days, rng
    )
    df_tracking, stats = generate_tracking_events(
        args.parcels,
        args.events,
        args.hubs,
        start_ts,
        created_sec,
        sla_sec,
        origin_idx,
        dest_idx,
        df_hub["capacity_per_hour"].to_numpy(),
        rng,
    )

    t_gen = time.perf_counter() - t0
    throughput = args.events / t_gen

    hub_path = out_dir / "hub.parquet"
    parcel_path = out_dir / "parcel.parquet"
    tracking_path = out_dir / "tracking.parquet"

    pq.write_table(pa.Table.from_pandas(df_hub, preserve_index=False), hub_path, compression="zstd")
    pq.write_table(pa.Table.from_pandas(df_parcel, preserve_index=False), parcel_path, compression="zstd")
    pq.write_table(pa.Table.from_pandas(df_tracking, preserve_index=False), tracking_path, compression="zstd")

    if args.zip_out:
        zip_path = Path(args.zip_out)
        zip_path.parent.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_STORED) as zf:
            zf.write(hub_path, arcname="hub.parquet")
            zf.write(parcel_path, arcname="parcel.parquet")
            zf.write(tracking_path, arcname="tracking.parquet")

    t_total = time.perf_counter() - t0
    print(f"Generated {args.events:,} events, {args.parcels:,} parcels, {args.hubs} hubs")
    print(f"Generation time: {t_gen:.2f}s ({throughput:,.0f} events/sec) | Total w/ I/O: {t_total:.2f}s")
    print("Stats:", stats)


if __name__ == "__main__":
    main()