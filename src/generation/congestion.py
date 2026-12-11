from __future__ import annotations

import numpy as np

def congestion_backlog_from_counts(
    counts: np.ndarray,
    capacities: np.ndarray,
) -> np.ndarray:
    """Calculate a shared hourly backlog table from all batch arrivals."""
    backlog_hours = np.zeros(counts.shape, dtype=np.float32)
    for hub_idx, capacity in enumerate(capacities):
        queue = 0.0
        row = counts[hub_idx]
        for hour_idx in range(counts.shape[1]):
            queue = max(0.0, queue + row[hour_idx] - float(capacity))
            backlog_hours[hub_idx, hour_idx] = queue / float(capacity)
    return backlog_hours


def congestion_delays_from_backlog(
    hub_indices: np.ndarray,
    arrival_hours: np.ndarray,
    backlog_hours: np.ndarray,
) -> np.ndarray:
    max_hour = backlog_hours.shape[1] - 1
    delays = backlog_hours[
        hub_indices,
        np.clip(arrival_hours, 0, max_hour),
    ] * 3600.0
    return delays.astype(np.int64)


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

    backlog_hours = congestion_backlog_from_counts(counts, capacities)
    return congestion_delays_from_backlog(hub_indices, arrival_hours, backlog_hours)

