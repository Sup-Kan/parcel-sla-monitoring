from datetime import datetime, timezone

from parcel_status.pipeline import compute_states
from storage.spark import create_spark


def test_as_of_state_late_and_terminal_rules():
    spark = create_spark("test-f02-state")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        parcels = spark.sql("""
            SELECT * FROM VALUES
              ('P1', TIMESTAMP '2026-01-01 00:00:00', TIMESTAMP '2026-01-02 00:00:00', 'H1', 'H2', 'STANDARD', 1.0),
              ('P2', TIMESTAMP '2026-01-01 00:00:00', TIMESTAMP '2026-01-02 00:00:00', 'H1', 'H2', 'EXPRESS', 1.0),
              ('P3', TIMESTAMP '2026-01-01 00:00:00', TIMESTAMP '2026-01-03 00:00:00', 'H1', 'H2', 'ECONOMY', 1.0),
              ('P4', TIMESTAMP '2026-01-01 00:00:00', TIMESTAMP '2026-01-02 00:00:00', 'H1', 'H2', 'STANDARD', 1.0)
            AS p(parcel_id, created_time, promised_time, origin_hub, dest_hub, service_type, weight_kg)
        """)
        events = spark.sql("""
            SELECT * FROM VALUES
              ('e1', 'P1', TIMESTAMP '2026-01-01 01:00:00', TIMESTAMP '2026-01-01 01:01:00', 'FAILED', true),
              ('e2', 'P1', TIMESTAMP '2026-01-02 01:00:00', TIMESTAMP '2026-01-02 01:01:00', 'RETURNED', true),
              ('e3', 'P2', TIMESTAMP '2026-01-02 02:00:00', TIMESTAMP '2026-01-02 02:01:00', 'DELIVERED', true),
              ('e4', 'P3', TIMESTAMP '2026-01-01 00:30:00', TIMESTAMP '2026-01-01 00:31:00', 'CREATED', true),
              ('e5', 'P4', TIMESTAMP '2026-01-02 01:00:00', TIMESTAMP '2026-01-02 01:01:00', 'FAILED', true),
              ('e6', 'P2', TIMESTAMP '2026-01-06 00:00:00', TIMESTAMP '2026-01-06 00:01:00', 'RETURNED', true)
            AS e(event_id, parcel_id, event_time, ingest_time, status, is_transition_valid)
        """)

        states = compute_states(parcels, events, datetime(2026, 1, 5, tzinfo=timezone.utc))
        got = {r.parcel_id: (r.final_status, r.is_late, r.late_reason) for r in states.collect()}

        assert got == {
            "P1": ("RETURNED", False, None),
            "P2": ("DELIVERED", True, "DELIVERED_AFTER_PROMISE"),
            "P3": ("CREATED", True, "UNFINISHED_AFTER_PROMISE"),
            "P4": ("FAILED", False, None),
        }
    finally:
        spark.stop()
