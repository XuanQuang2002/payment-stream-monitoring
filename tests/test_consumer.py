# Reuse the helpers that build a real simulator event
from test_validation import to_bytes, valid_event

from consumer_rt.consumer import handle_message
from consumer_rt.storage import connect


class FakeMessage:
    """Stands in for a Kafka Message, with only the methods handle_message uses."""

    def __init__(self, value: bytes | None):
        self._value = value

    def value(self) -> bytes | None:
        return self._value

    def topic(self) -> str:
        return "transaction-events"

    def partition(self) -> int:
        return 0

    def offset(self) -> int:
        return 7


def test_valid_event_is_stored_then_duplicate_is_skipped(tmp_path):
    conn = connect(str(tmp_path / "test.db"))
    msg = FakeMessage(to_bytes(valid_event()))

    assert handle_message(conn, msg) == "stored"
    assert handle_message(conn, msg) == "duplicate"


def test_invalid_event_is_not_stored(tmp_path):
    conn = connect(str(tmp_path / "test.db"))

    assert handle_message(conn, FakeMessage(b"not json")) == "invalid"
    assert conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == 0


def test_empty_message_is_invalid_not_a_crash(tmp_path):
    conn = connect(str(tmp_path / "test.db"))

    assert handle_message(conn, FakeMessage(None)) == "invalid"
