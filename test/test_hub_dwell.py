from datetime import datetime, timezone

from hub_dwell.cli import compute_dwell
from storage.spark import create_spark


def test_closed_and_open_hub_dwell_at_as_of():
    spark = create_spark("test-f04-dwell")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        events = spark.sql("""
            SELECT * FROM VALUES
              ('P1', 'e1', 'H1', TIMESTAMP '2026-01-01 01:00:00', 'IN_TRANSIT', true),
              ('P1', 'e2', 'H2', TIMESTAMP '2026-01-01 03:00:00', 'OUT_FOR_DELIVERY', true),
              ('P2', 'e3', 'H2', TIMESTAMP '2026-01-01 04:00:00', 'IN_TRANSIT', true),
              ('P3', 'e4', 'H3', TIMESTAMP '2026-01-01 06:00:00', 'IN_TRANSIT', true)
            AS e(parcel_id, event_id, hub_id, event_time, status, is_transition_valid)
        """).filter("event_time <= TIMESTAMP '2026-01-01 05:00:00'")

        cutoff_epoch_s = int(datetime(2026, 1, 1, 5, 0, tzinfo=timezone.utc).timestamp())
        result = compute_dwell(events, cutoff_epoch_s)
        got = {r.event_id: (r.is_open, r.dwell_s, r.open_age_s) for r in result.collect()}

        assert got == {"e1": (False, 7200, None), "e3": (True, None, 3600)}
    finally:
        spark.stop()
