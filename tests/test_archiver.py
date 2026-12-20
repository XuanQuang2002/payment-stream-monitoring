import pytest
from botocore.exceptions import ClientError
from test_archiver_lake import FakeS3, s3_error
from test_consumer import FakeMessage
from test_validation import to_bytes, valid_event

import archiver.archiver
from archiver.archiver import BATCH_SECONDS, BATCH_SIZE, batch_is_due, flush, read_record, run


class FakeConsumer:
    """Counts commits, the only consumer call flush() makes."""

    def __init__(self):
        self.commits = 0

    def commit(self, asynchronous: bool) -> None:
        self.commits += 1


class BrokenS3(FakeS3):
    """Every write fails, like SeaweedFS being down."""

    def put_object(self, Bucket: str, Key: str, Body: bytes, ContentType: str) -> None:
        raise s3_error("503")


class ScriptedConsumer(FakeConsumer):
    """poll() returns the given messages, then stops the loop the way Ctrl+C does."""

    def __init__(self, messages: list[FakeMessage]):
        super().__init__()
        self.messages = messages

    def subscribe(self, topics: list[str], on_assign: object) -> None:
        pass

    def poll(self, timeout: float) -> FakeMessage:
        if not self.messages:
            raise KeyboardInterrupt
        return self.messages.pop(0)


def new_counts() -> dict[str, int]:
    return {"archived": 0, "invalid": 0}


def test_valid_event_becomes_a_record():
    counts = new_counts()

    record = read_record(FakeMessage(to_bytes(valid_event())), counts)

    assert record["partition"] == 0
    assert record["offset"] == 7
    assert record["path"] == "date=2026-01-01/event_type=transaction.created"
    assert counts["invalid"] == 0


def test_invalid_event_is_skipped_and_counted():
    counts = new_counts()

    assert read_record(FakeMessage(b"not json"), counts) is None
    assert read_record(FakeMessage(None), counts) is None
    assert counts["invalid"] == 2


def test_empty_poll_is_not_counted():
    counts = new_counts()

    assert read_record(None, counts) is None
    assert counts["invalid"] == 0


def test_batch_is_due_when_full_or_old_but_never_when_empty():
    assert batch_is_due(BATCH_SIZE, started=100, now=100) is True
    assert batch_is_due(1, started=100, now=100 + BATCH_SECONDS) is True
    assert batch_is_due(1, started=100, now=101) is False
    assert batch_is_due(0, started=0, now=1000) is False


def test_flush_writes_files_then_commits():
    consumer, client = FakeConsumer(), FakeS3()
    record = read_record(FakeMessage(to_bytes(valid_event())), new_counts())

    flush(consumer, client, "raw-events", [record])

    assert list(client.objects) == [
        "raw-events/date=2026-01-01/event_type=transaction.created/part-0-7-7.jsonl"
    ]
    assert consumer.commits == 1


def test_failed_write_does_not_commit():
    consumer = FakeConsumer()
    record = read_record(FakeMessage(to_bytes(valid_event())), new_counts())

    with pytest.raises(ClientError):
        flush(consumer, BrokenS3(), "raw-events", [record])
    assert consumer.commits == 0


def test_an_invalid_event_at_the_end_is_still_committed(tmp_path, monkeypatch):
    monkeypatch.setattr(archiver.archiver, "HEARTBEAT_PATH", str(tmp_path / "heartbeat"))
    monkeypatch.setattr(archiver.archiver, "BATCH_SECONDS", 0)
    consumer = ScriptedConsumer([FakeMessage(b"not json")])
    s3 = FakeS3()
    counts = {"archived": 0, "invalid": 0}

    with pytest.raises(KeyboardInterrupt):
        run(consumer, s3, "raw-events", counts)

    assert consumer.commits == 1
    assert s3.objects == {}
    assert counts == {"archived": 0, "invalid": 1}
