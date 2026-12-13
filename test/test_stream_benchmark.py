import json

from benchmark_stream import _caught_up, _offsets_for_topic, _percentile


def test_kafka_progress_offsets_and_batch_latency_percentile():
    offsets = json.dumps({"p16-bench-run": {"0": 15, "1": 22}})
    assert _offsets_for_topic(offsets, "p16-bench-run") == {0: 15, 1: 22}
    assert _caught_up({"sources": [{"endOffset": offsets}]}, "p16-bench-run", {0: 14, 1: 22})
    assert not _caught_up({"sources": [{"endOffset": offsets}]}, "p16-bench-run", {0: 16, 1: 22})
    assert _percentile([1.0, 2.0, 3.0, 4.0, 5.0], 0.95) == 4.8
