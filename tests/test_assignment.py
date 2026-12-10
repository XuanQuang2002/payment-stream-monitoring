import logging

from confluent_kafka import TopicPartition

from common.assignment import describe_offset, log_assignment


class FakeConsumer:
    """Returns fixed committed offsets instead of asking a broker."""

    def __init__(self, committed: list[TopicPartition]) -> None:
        self._committed = committed

    def committed(self, partitions: list[TopicPartition], timeout: float) -> list[TopicPartition]:
        return self._committed


def test_describe_offset():
    assert describe_offset(1834) == "1834"
    assert describe_offset(-1001) == "earliest (no commit yet)"


def test_log_assignment_writes_one_line_per_partition(caplog):
    committed = [
        TopicPartition("transaction-events", 0, 1834),
        TopicPartition("transaction-events", 1, -1001),
    ]
    caplog.set_level(logging.INFO, logger="assignment")

    log_assignment(FakeConsumer(committed), [])

    assert caplog.messages == [
        "Assigned transaction-events[0], resuming at offset 1834",
        "Assigned transaction-events[1], resuming at offset earliest (no commit yet)",
    ]
