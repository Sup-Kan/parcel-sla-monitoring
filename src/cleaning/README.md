# F01 Cleaning Package

- `schema.py`: input schema validation and bounded timestamp staging for Spark-compatible Parquet.
- `quality.py`: row reason codes, duplicate/error outputs, and dimension cleaning.
- `pipeline.py`: orchestration, transition checks, and the event-level parcel/tracking/hub join.
- `cli.py`: command-line arguments and reporting.
- `src/clean_logistics_data.py`: stable entry point retained for existing commands.

The joined output is written to `clean_output/clean/parcel_tracking_hub/` at one row
per deduplicated tracking event. It joins `tracking.parcel_id` to `parcel.parcel_id`
and `tracking.hub_id` to the hub where that event occurred. The pipeline checks that
the joined row count equals the cleaned tracking row count before writing the summary.
