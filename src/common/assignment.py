"""Log which partitions a consumer was given and the committed offset it resumes from."""

import logging

from confluent_kafka import Consumer, TopicPartition

logger = logging.getLogger("assignment")


def describe_offset(offset: int) -> str:
    if offset < 0:
        return "earliest (no commit yet)"
    return str(offset)


def log_assignment(consumer: Consumer, partitions: list[TopicPartition]) -> None:
    """on_assign callback for subscribe(): one line per partition."""
    for tp in consumer.committed(partitions, timeout=10):
        logger.info(
            "Assigned %s[%d], resuming at offset %s",
            tp.topic,
            tp.partition,
            describe_offset(tp.offset),
        )
