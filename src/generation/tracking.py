from __future__ import annotations

import numpy as np
import pandas as pd

from .congestion import congestion_delays_from_backlog, simulate_hub_congestion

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
    duplicate_rate: float = 0.01,
    late_event_rate: float = 0.02,
    invalid_transition_rate: float = 0.005,
    sla_late_rate: float = 0.08,
    *,
    duplicate_count: int | None = None,
    late_event_count: int | None = None,
    invalid_transition_count: int | None = None,
    terminal_status_per_parcel: np.ndarray | None = None,
    sla_late_mask: np.ndarray | None = None,
    parcel_id_start: int = 0,
    event_id_start: int = 0,
    congestion_backlog_hours: np.ndarray | None = None,
    collect_congestion_counts: bool = False,
) -> tuple[pd.DataFrame | None, dict, pd.DataFrame | None, np.ndarray | None]:
    n_dups = int(round(target_events * duplicate_rate)) if duplicate_count is None else int(duplicate_count)
    n_base_events = target_events - n_dups  # 4,950,000 base events

    # Final outcome per parcel: 90% delivered, 5% final failure, 5% returned
    # after a FAILED delivery attempt. This preserves the prior 90/5/5 outcome mix.
    if terminal_status_per_parcel is None:
        terminal_status_per_parcel = rng.choice([4, 5, 6], size=n_parcels, p=[0.90, 0.05, 0.05]).astype(np.int8)
    else:
        terminal_status_per_parcel = np.asarray(terminal_status_per_parcel, dtype=np.int8)
        if len(terminal_status_per_parcel) != n_parcels:
            raise ValueError("terminal_status_per_parcel length must equal n_parcels")
    is_returned_parcel = terminal_status_per_parcel == 6

    k_hops = rng.choice([2, 3, 4, 5], size=n_parcels, p=[0.05, 0.10, 0.30, 0.55])
    events_per_parcel = k_hops + 4 + is_returned_parcel.astype(np.int8)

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
    parcel_terminal = np.repeat(terminal_status_per_parcel, events_per_parcel)

    # Status codes: 0=CREATED, 1=PICKED, 2=IN_TRANSIT, 3=OUT_FOR_DELIVERY,
    # 4=DELIVERED, 5=FAILED, 6=RETURNED.
    status_code = np.full(n_base_events, 2, dtype=np.int8)
    status_code[step_idx == 0] = 0
    status_code[step_idx == 1] = 1
    parcel_is_returned = np.repeat(is_returned_parcel, events_per_parcel)
    out_for_delivery_mask = step_idx == (total_steps - np.where(parcel_is_returned, 3, 2))
    status_code[out_for_delivery_mask] = 3
    failed_attempt_mask = parcel_is_returned & (step_idx == total_steps - 2)
    status_code[failed_attempt_mask] = 5
    final_mask = step_idx == (total_steps - 1)
    status_code[final_mask] = parcel_terminal[final_mask]

    hub_idx_arr = rng.integers(0, n_hubs, size=n_base_events, dtype=np.int16)
    p_origin = np.repeat(origin_idx, events_per_parcel)
    p_dest = np.repeat(dest_idx, events_per_parcel)

    hub_idx_arr[status_code <= 1] = p_origin[status_code <= 1]
    hub_idx_arr[(status_code >= 3) & (status_code <= 5)] = p_dest[(status_code >= 3) & (status_code <= 5)]
    hub_idx_arr[status_code == 6] = p_origin[status_code == 6]

    delivered_parcels = np.flatnonzero(terminal_status_per_parcel == 4)
    if sla_late_mask is None:
        n_late_delivered = int(round(len(delivered_parcels) * sla_late_rate))
        late_delivered_idx = rng.choice(delivered_parcels, size=n_late_delivered, replace=False)
        is_late_parcel = np.zeros(n_parcels, dtype=bool)
        is_late_parcel[late_delivered_idx] = True
    else:
        is_late_parcel = np.asarray(sla_late_mask, dtype=bool)
        if len(is_late_parcel) != n_parcels or np.any(is_late_parcel & (terminal_status_per_parcel != 4)):
            raise ValueError("sla_late_mask must flag only delivered parcels in this batch")
        n_late_delivered = int(is_late_parcel.sum())
    completion_ratio = rng.uniform(0.42, 0.94, size=n_parcels)
    completion_ratio[is_late_parcel] = rng.uniform(1.03, 1.45, size=n_late_delivered)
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
    transit_hubs = hub_idx_arr[transit_mask]
    histogram_width = int(arrival_hours.max()) + 49 if len(arrival_hours) else 1
    congestion_counts = np.zeros((n_hubs, histogram_width), dtype=np.int32)
    np.add.at(congestion_counts, (transit_hubs, arrival_hours), 1)
    if collect_congestion_counts:
        return None, {}, None, congestion_counts
    if congestion_backlog_hours is None:
        congestion_delay = simulate_hub_congestion(transit_hubs, arrival_hours, hub_capacities)
    else:
        congestion_delay = congestion_delays_from_backlog(
            transit_hubs, arrival_hours, congestion_backlog_hours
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
    p_late_mask = np.repeat(is_late_parcel, events_per_parcel)
    clamp_mask = final_mask & (~p_late_mask) & (event_sec > p_promised_sec)
    event_sec[clamp_mask] = p_promised_sec[clamp_mask] - rng.integers(60, 1800, size=clamp_mask.sum())
    boost_mask = final_mask & p_late_mask & (event_sec <= p_promised_sec)
    event_sec[boost_mask] = p_promised_sec[boost_mask] + rng.integers(300, 7200, size=boost_mask.sum())

    # Create exactly one invalid adjacent edge per selected parcel. Replacing
    # an intermediate IN_TRANSIT with OUT_FOR_DELIVERY keeps its prior edge
    # valid and makes the following OUT_FOR_DELIVERY -> IN_TRANSIT edge invalid.
    base_pair_count = n_base_events - n_parcels
    n_invalid = (
        int(round(base_pair_count * invalid_transition_rate))
        if invalid_transition_count is None
        else int(invalid_transition_count)
    )
    event_pos = np.arange(n_base_events)
    next_pos = np.minimum(event_pos + 1, n_base_events - 1)
    candidate_mask = (
        (step_idx >= 3) & (step_idx < total_steps - 3) &
        (status_code == 2) & (status_code[next_pos] == 2)
    )
    candidates = np.flatnonzero(candidate_mask)
    if n_invalid > len(candidates):
        raise ValueError("Not enough intermediate IN_TRANSIT events to inject requested invalid transitions.")
    invalid_idx = np.empty(n_invalid, dtype=np.int64)
    selected_invalid = np.zeros(n_base_events, dtype=bool)
    selected_count = 0
    for candidate in rng.permutation(candidates):
        previous_is_same_parcel = (
            candidate > 0 and parcel_idx_arr[candidate - 1] == parcel_idx_arr[candidate]
        )
        next_is_same_parcel = (
            candidate + 1 < n_base_events
            and parcel_idx_arr[candidate + 1] == parcel_idx_arr[candidate]
        )
        if previous_is_same_parcel and selected_invalid[candidate - 1]:
            continue
        if next_is_same_parcel and selected_invalid[candidate + 1]:
            continue
        invalid_idx[selected_count] = candidate
        selected_invalid[candidate] = True
        selected_count += 1
        if selected_count == n_invalid:
            break
    if selected_count != n_invalid:
        raise ValueError("Could not place the requested number of non-overlapping invalid transitions.")
    status_code[invalid_idx] = 3

    # Set the exact late-event count after duplicate rows are added, using all
    # tracking rows as the denominator. Non-late lag is at most five minutes.
    ingest_sec = event_sec + rng.integers(1, 300, size=n_base_events, dtype=np.int64)

    # Inject 1.0% duplicate events (~50,000 events)
    dup_src_idx = rng.choice(n_base_events, size=n_dups, replace=False)
    all_parcel_idx = np.concatenate([parcel_idx_arr, parcel_idx_arr[dup_src_idx]])
    all_hub_idx = np.concatenate([hub_idx_arr, hub_idx_arr[dup_src_idx]])
    all_event_sec = np.concatenate([event_sec, event_sec[dup_src_idx]])
    all_ingest_sec = np.concatenate([ingest_sec, ingest_sec[dup_src_idx]])
    all_status_code = np.concatenate([status_code, status_code[dup_src_idx]])
    all_source_idx = np.concatenate([np.arange(n_base_events, dtype=np.int32), dup_src_idx])
    all_is_duplicate = np.concatenate([np.zeros(n_base_events, dtype=bool), np.ones(n_dups, dtype=bool)])

    n_late_ingest = (
        int(round(target_events * late_event_rate))
        if late_event_count is None
        else int(late_event_count)
    )
    late_ingest_idx = rng.choice(target_events, size=n_late_ingest, replace=False)
    all_ingest_sec[late_ingest_idx] = all_event_sec[late_ingest_idx] + rng.integers(
        900, 21600, size=n_late_ingest, dtype=np.int64
    )

    # Sort all 5,000,000 events by ingest_time
    order = np.argsort(all_ingest_sec, kind="mergesort")
    all_parcel_idx = all_parcel_idx[order]
    all_hub_idx = all_hub_idx[order]
    all_event_sec = all_event_sec[order]
    all_ingest_sec = all_ingest_sec[order]
    all_status_code = all_status_code[order]
    all_source_idx = all_source_idx[order]
    all_is_duplicate = all_is_duplicate[order]

    status_labels = np.array(
        ["CREATED", "PICKED", "IN_TRANSIT", "OUT_FOR_DELIVERY", "DELIVERED", "FAILED", "RETURNED"]
    )
    hub_id_arr = np.array([f"HUB_{i:03d}" for i in range(1, n_hubs + 1)])
    parcel_id_arr = np.array([
        f"PRC_{i:07d}" for i in range(parcel_id_start + 1, parcel_id_start + n_parcels + 1)
    ])

    base_epoch = int(start_ts.timestamp())
    event_dt = pd.to_datetime(base_epoch + all_event_sec, unit="s", utc=True)
    ingest_dt = pd.to_datetime(base_epoch + all_ingest_sec, unit="s", utc=True)

    event_ids = [f"EVT_{i:08d}" for i in range(event_id_start + 1, event_id_start + target_events + 1)]
    base_event_id_by_source = np.empty(n_base_events, dtype=object)
    base_rows = np.flatnonzero(~all_is_duplicate)
    base_event_id_by_source[all_source_idx[base_rows]] = np.asarray(event_ids, dtype=object)[base_rows]
    source_event_ids = base_event_id_by_source[all_source_idx]
    ground_truth = pd.DataFrame({
        "event_id": event_ids,
        "parcel_id": parcel_id_arr[all_parcel_idx],
        "source_event_id": source_event_ids,
        "is_duplicate_copy": all_is_duplicate,
        "is_injected_invalid_transition": np.isin(all_source_idx, invalid_idx),
        "is_injected_late_event": np.isin(np.arange(target_events)[order], late_ingest_idx),
        "is_sla_late_delivered_parcel": is_late_parcel[all_parcel_idx],
    })

    truth_mask = (
        ground_truth["is_duplicate_copy"]
        | ground_truth["is_injected_invalid_transition"]
        | ground_truth["is_injected_late_event"]
        | ground_truth["is_sla_late_delivered_parcel"]
    )
    ground_truth = ground_truth.loc[truth_mask].reset_index(drop=True)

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

    returned_parcels = int((terminal_status_per_parcel == 6).sum())
    final_failed_parcels = int((terminal_status_per_parcel == 5).sum())
    stats = {
        "total_events": target_events,
        "base_events": n_base_events,
        "duplicate_events": n_dups,
        "late_ingest_events": n_late_ingest,
        "invalid_transition_events": n_invalid,
        "invalid_transition_rate_denominator_after_dedup": int(base_pair_count),
        "late_sla_parcels": int(is_late_parcel.sum()),
        "delivered_parcels": int(len(delivered_parcels)),
        "failed_parcels": final_failed_parcels,
        "failed_attempt_parcels": final_failed_parcels + returned_parcels,
        "returned_after_failed_parcels": returned_parcels,
        "returned_parcels": returned_parcels,
        "max_congestion_delay_sec": int(congestion_delay.max()),
        "congested_events_count": int((congestion_delay > 0).sum()),
    }
    return df_tracking, stats, ground_truth, congestion_counts

