import json

import pytest
from test_validation import to_bytes, valid_event

from consumer_rt.consumer import handle_message
from consumer_rt.storage import connect


class FakeMessage:
    """Stands in for a Kafka Message, with only the methods our code uses."""

    def __init__(self, value: bytes | None, key: bytes = b"C123"):
        self._value = value
        self._key = key

    def value(self) -> bytes | None:
        return self._value

    def key(self) -> bytes:
        return self._key

    def topic(self) -> str:
        return "transaction-events"

    def partition(self) -> int:
        return 0

    def offset(self) -> int:
        return 7

    def error(self) -> None:
        return None


class FakeProducer:
    """Records what would be sent. flush() reports `error` (None means success)."""

    def __init__(self, error: str | None = None):
        self.error = error
        self.sent: list[tuple[str, bytes, bytes]] = []
        self._callbacks = []

    def produce(self, topic: str, key: bytes, value: bytes, on_delivery) -> None:
        self.sent.append((topic, key, value))
        self._callbacks.append(on_delivery)

    def flush(self, timeout: float) -> int:
        for callback in self._callbacks:
            callback(self.error, None)
        self._callbacks = []
        return 0


def test_valid_event_is_stored_then_duplicate_is_skipped(tmp_path):
    conn = connect(str(tmp_path / "test.db"))
    producer = FakeProducer()
    msg = FakeMessage(to_bytes(valid_event()))

    assert handle_message(conn, producer, msg) == "stored"
    assert handle_message(conn, producer, msg) == "duplicate"
    assert producer.sent == []


def test_invalid_event_goes_to_dead_letter_not_sqlite(tmp_path):
    conn = connect(str(tmp_path / "test.db"))
    producer = FakeProducer()

    assert handle_message(conn, producer, FakeMessage(b"not json")) == "invalid"

    assert conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == 0
    topic, key, _ = producer.sent[0]
    assert topic == "dead-letter-events"
    assert key == b"C123"


def test_empty_message_is_invalid_not_a_crash(tmp_path):
    conn = connect(str(tmp_path / "test.db"))

    assert handle_message(conn, FakeProducer(), FakeMessage(None)) == "invalid"


def risky_event() -> dict:
    """60,000 is large for a payment; the balances still add up, so only large_amount fires."""
    event = valid_event()
    event["payload"]["amount"] = 60_000.0
    event["payload"]["newbalanceOrig"] = 110136.0
    return event


def test_alert_is_published_and_published_again_for_a_duplicate(tmp_path):
    conn = connect(str(tmp_path / "test.db"))
    producer = FakeProducer()
    msg = FakeMessage(to_bytes(risky_event()))

    assert handle_message(conn, producer, msg) == "stored"
    assert handle_message(conn, producer, msg) == "duplicate"

    assert [(topic, key) for topic, key, _ in producer.sent] == [
        ("risk-alerts", b"C1231006815"),
        ("risk-alerts", b"C1231006815"),
    ]
    first, second = (json.loads(value) for _, _, value in producer.sent)
    assert first["rule"] == "large_amount"
    assert first["alert_id"] == second["alert_id"]


def test_failed_alert_publish_stops_after_the_event_is_stored(tmp_path):
    conn = connect(str(tmp_path / "test.db"))
    producer = FakeProducer(error="broker unavailable")

    with pytest.raises(RuntimeError, match="risk-alert write failed"):
        handle_message(conn, producer, FakeMessage(to_bytes(risky_event())))

    # Stored but not published: the offset is not committed, so redelivery publishes it
    assert conn.execute("SELECT COUNT(*) FROM alerts").fetchone() == (1,)
