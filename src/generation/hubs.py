from __future__ import annotations

import numpy as np
import pandas as pd

def generate_hubs(n_hubs: int, rng: np.random.Generator) -> pd.DataFrame:
    regions = ["NORTH", "CENTRAL", "SOUTH", "HIGHLAND", "MEKONG"]
    region_probs = [0.30, 0.18, 0.34, 0.08, 0.10]

    hub_ids = [f"HUB_{i:03d}" for i in range(1, n_hubs + 1)]
    hub_regions = rng.choice(regions, size=n_hubs, p=region_probs)

    # 15% mega hubs (high capacity), 35% regional hubs, 50% local hubs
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

