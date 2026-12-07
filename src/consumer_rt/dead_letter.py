"""Send events that fail validation to the dead-letter topic, with the reason."""

import json
from datetime import UTC, datetime

from confluent_kafka import Message, Producer

from consumer_rt.delivery import produce_and_wait

DEAD_LETTER_TOPIC = "dead-letter-events"


def make_dead_letter_producer(bootstrap_servers: str) -> Producer:
    return Producer({"bootstrap.servers": bootstrap_servers, "acks": "all"})


def build_dead_letter(msg: Message, reason: str, failed_at: str) -> dict:
    """Everything needed to find and fix the bad event later."""
    raw = msg.value() if msg.value() is not None else b""
    return {
        "reason": reason,
        "source_topic": msg.topic(),
        "source_partition": msg.partition(),
        "source_offset": msg.offset(),
        "failed_at": failed_at,
        "original_value": raw.decode("utf-8", errors="replace"),
    }


def send_to_dead_letter(producer: Producer, msg: Message, reason: str) -> None:
    """Send one dead-letter message and wait for the broker. Raises if it was not stored."""
    dead_letter = build_dead_letter(msg, reason, datetime.now(UTC).isoformat())
    value = json.dumps(dead_letter).encode("utf-8")
    produce_and_wait(producer, DEAD_LETTER_TOPIC, [(msg.key(), value)], "dead-letter")
