from __future__ import annotations

import numpy as np
import pandas as pd

def generate_parcels(
    n_parcels: int,
    n_hubs: int,
    start_ts: pd.Timestamp,
    duration_seconds: int,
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

    n_hours = int(np.ceil(duration_seconds / 3600))
    hour_offsets = np.arange(n_hours, dtype=np.int64)
    seconds_available = np.minimum(3600, duration_seconds - hour_offsets * 3600)
    weights_by_hour = np.tile(hour_weights, int(np.ceil(n_hours / 24)))[:n_hours]
    weights_by_hour *= seconds_available / 3600.0
    weights_by_hour /= weights_by_hour.sum()
    hours = rng.choice(n_hours, size=n_parcels, p=weights_by_hour)
    secs_in_hour = np.floor(rng.random(n_parcels) * seconds_available[hours]).astype(np.int64)

    created_sec = (hours * 3600 + secs_in_hour).astype(np.int64)
    created_sec = np.minimum(created_sec, duration_seconds - 1)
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

    weights = np.round(np.clip(rng.lognormal(mean=0.4, sigma=0.8, size=n_parcels), 0.1, 30.0), 2)

    base_epoch = int(start_ts.timestamp())
    created_dt = pd.to_datetime(base_epoch + created_sec, unit="s", utc=True)
    promised_dt = pd.to_datetime(base_epoch + promised_sec, unit="s", utc=True)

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

