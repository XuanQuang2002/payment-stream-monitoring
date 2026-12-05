"""Send events that fail validation to the dead-letter topic, with the reason."""

import json
from datetime import UTC, datetime

from confluent_kafka import KafkaError, Message, Producer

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
    delivery_errors: list[KafkaError] = []

    def on_delivery(err: KafkaError | None, _msg: Message) -> None:
        if err is not None:
            delivery_errors.append(err)

    dead_letter = build_dead_letter(msg, reason, datetime.now(UTC).isoformat())
    producer.produce(
        DEAD_LETTER_TOPIC,
        key=msg.key(),
        value=json.dumps(dead_letter).encode("utf-8"),
        on_delivery=on_delivery,
    )
    not_delivered = producer.flush(10)
    if not_delivered or delivery_errors:
        raise RuntimeError(f"dead-letter write failed: {delivery_errors or 'timeout'}")
