from cleaning.pipeline import ALLOWED_TRANSITIONS, mark_transition_validity
from storage.spark import create_spark


def test_first_tracking_event_must_be_created():
    spark = create_spark("test-first-tracking-event")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        events = spark.sql("""
            SELECT * FROM VALUES
                ('valid', 'v1', 'CREATED', TIMESTAMP '2026-01-01 00:00:00'),
                ('valid', 'v2', 'PICKED', TIMESTAMP '2026-01-01 01:00:00'),
                ('invalid', 'i1', 'IN_TRANSIT', TIMESTAMP '2026-01-01 00:00:00'),
                ('invalid', 'i2', 'DELIVERED', TIMESTAMP '2026-01-01 01:00:00')
            AS events(parcel_id, event_id, status, event_time)
        """)

        result = mark_transition_validity(events, ALLOWED_TRANSITIONS)
        validity = {
            row.event_id: row.is_transition_valid
            for row in result.select("event_id", "is_transition_valid").collect()
        }

        assert validity == {"v1": True, "v2": True, "i1": False, "i2": False}
    finally:
        spark.stop()
