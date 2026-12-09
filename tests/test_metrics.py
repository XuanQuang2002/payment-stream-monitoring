from datetime import UTC, datetime

from prometheus_client import REGISTRY
from test_consumer import FakeProducer
from test_validation import valid_event

from consumer_rt.consumer import store_and_alert
from consumer_rt.metrics import RESULTS, latency_seconds
from consumer_rt.storage import connect


def test_latency_is_the_time_from_producer_to_storage():
    stored_at = datetime(2026, 12, 3, 6, 51, 15, 500_000, tzinfo=UTC)

    assert latency_seconds("2026-12-03T06:51:14+00:00", stored_at) == 1.5


def test_storing_an_event_records_one_latency(tmp_path):
    conn = connect(str(tmp_path / "test.db"))
    before = REGISTRY.get_sample_value("consumer_rt_latency_seconds_count")

    store_and_alert(conn, FakeProducer(), valid_event())

    assert REGISTRY.get_sample_value("consumer_rt_latency_seconds_count") == before + 1


def test_every_result_series_exists_from_the_start():
    for result in RESULTS:
        assert REGISTRY.get_sample_value("consumer_rt_events_total", {"result": result}) is not None
