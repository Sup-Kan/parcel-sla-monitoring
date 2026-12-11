# Dataset generation

`src/generate_logistics_data.py` is the stable CLI entry point. Its implementation
is split across the modules in `src/generation/`. It creates a synthetic dataset
using the PROJECT_16 rules. Its default output directory is `data/`; it writes `hub.parquet`,
`parcel.parquet`, and `tracking.parquet` there. Running it again with the same
output path replaces those files and the generated metadata files in that
directory. Set `--out-dir` to another path to keep the output separate from an
existing dataset.

The output directory also contains a generation manifest (seed, rule targets,
counts, byte sizes, SHA-256 checksums) and a sparse `ground_truth.csv` for
injected duplicate copies, late events, and invalid-transition events. The
ground-truth labels (including the parcels designated late against SLA)
remain outside the three Parquet feature tables.

Default targets are 600,000 parcels, 100 hubs, and 5,000,000 tracking rows:

```powershell
.\.venv\Scripts\python.exe -X utf8 src\generate_logistics_data.py --out-dir data
```

Rates and reproducibility controls can be changed with `--seed`,
`--start-time`, `--end-time` or `--days`, `--sla-late-rate`,
`--duplicate-rate`, `--late-event-rate`, and `--invalid-transition-rate`.
Generation and Parquet sizing are controlled separately with `--batch-size`
and `--row-group-size`. `--batch-size` is the number of parcels
processed per tracking batch (default 25,000); reduce it to lower peak memory,
or increase it to reduce per-batch overhead. Timestamps are stored as UTC-aware
values; convert to `Asia/Ho_Chi_Minh` for display.

Generation uses two passes: the first aggregates hub/hour arrivals for a
consistent global congestion model; the second regenerates each batch and
appends it to Parquet. Ground-truth rows are appended sparsely. Exact anomaly
quotas are allocated across batches globally. Parcel-level arrays are still
kept in memory, but the five-million-row tracking DataFrame and its full-size
event arrays are no longer materialized at once. `--row-group-size` controls
Parquet row groups independently of `--batch-size`. Output rows are written in
batch order and sorted by `ingest_time` within each batch.

The 0.5% transition target is defined as invalid adjacent status pairs divided
by all adjacent pairs after natural-key duplicate removal. The SLA-late target
uses final `DELIVERED` parcels as its denominator. Duplicate and late-event
targets use all tracking rows as their denominator.
