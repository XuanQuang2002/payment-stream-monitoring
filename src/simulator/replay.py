"""Replay PaySim rows as JSON events into the Kafka topic `transaction-events`."""

import argparse
import csv
import json
import logging
import os
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from itertools import islice

from confluent_kafka import KafkaError, Message, Producer

from simulator.events import build_bad_event, build_event

TOPIC = "transaction-events"
PROGRESS_EVERY = 100

logger = logging.getLogger("simulator")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Replay PaySim CSV rows as Kafka events.")
    parser.add_argument("--csv", required=True, help="Path to the PaySim CSV file")
    parser.add_argument(
        "--rate", type=int, choices=[1, 10, 50], default=10, help="Events per second"
    )
    parser.add_argument("--limit", type=int, default=None, help="Stop after N rows (default: all)")
    parser.add_argument("--seed", type=int, default=42, help="Seed used in event_id")
    parser.add_argument(
        "--bad-every",
        type=int,
        default=None,
        help="Also send one invalid event after every N valid ones (default: none)",
    )
    args = parser.parse_args()
    if args.bad_every is not None and args.bad_every < 1:
        parser.error("--bad-every must be at least 1")
    return args


def read_rows(csv_path: str, limit: int | None) -> Iterator[tuple[int, dict[str, str]]]:
    """Yield (row_index, row) pairs. row_index starts at 0 for the first data row."""
    with open(csv_path, newline="") as f:
        reader = csv.DictReader(f)
        yield from islice(enumerate(reader), limit)


def wait_for_slot(start: float, sent: int, rate: int) -> None:
    """Sleep until event number `sent` is due.

    Using a schedule (start + sent / rate) instead of sleep(1 / rate) keeps the rate steady,
    because time spent building and sending an event does not add up as drift.
    """
    due = start + sent / rate
    delay = due - time.monotonic()
    if delay > 0:
        time.sleep(delay)


def is_bad_turn(sent: int, bad_every: int | None) -> bool:
    """True after every `bad_every`-th valid event."""
    return bad_every is not None and sent % bad_every == 0


def make_producer(bootstrap_servers: str) -> Producer:
    return Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "acks": "all",
            "enable.idempotence": True,
        }
    )


def event_key(event: dict) -> bytes:
    """Partition key = source account, so all events of one account stay in order."""
    return event["payload"]["nameOrig"].encode("utf-8")


def report_delivery(err: KafkaError | None, msg: Message, stats: dict[str, int]) -> None:
    """Called once per message, when the broker has confirmed or rejected it."""
    if err is not None:
        stats["failed"] += 1
        logger.error("Delivery failed: key=%s error=%s", msg.key(), err)
        return
    stats["ok"] += 1


def send_event(producer: Producer, event: dict, stats: dict[str, int]) -> None:
    producer.produce(
        TOPIC,
        key=event_key(event),
        value=json.dumps(event).encode("utf-8"),
        on_delivery=lambda err, msg: report_delivery(err, msg, stats),
    )
    producer.poll(0)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = parse_args()
    bootstrap_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    logger.info(
        "Replay started: csv=%s rate=%s limit=%s seed=%s bad_every=%s kafka=%s",
        args.csv,
        args.rate,
        args.limit,
        args.seed,
        args.bad_every,
        bootstrap_servers,
    )

    producer = make_producer(bootstrap_servers)
    stats = {"ok": 0, "failed": 0}
    start = time.monotonic()
    sent = 0
    bad = 0
    for row_index, row in read_rows(args.csv, args.limit):
        wait_for_slot(start, sent, args.rate)
        event = build_event(row, row_index, args.seed, datetime.now(UTC))
        send_event(producer, event, stats)
        sent += 1
        if is_bad_turn(sent, args.bad_every):
            send_event(producer, build_bad_event(event), stats)
            bad += 1
        if sent % PROGRESS_EVERY == 0:
            logger.info("Progress: sent=%d ok=%d failed=%d", sent, stats["ok"], stats["failed"])

    # Wait for the last messages to be confirmed before exiting
    not_delivered = producer.flush(10)
    elapsed = time.monotonic() - start
    logger.info(
        "Replay finished: valid=%d bad=%d ok=%d failed=%d not_delivered=%d in %.1f s",
        sent,
        bad,
        stats["ok"],
        stats["failed"],
        not_delivered,
        elapsed,
    )


if __name__ == "__main__":
    main()
