"""Archiver: read transaction events and write them to the data lake in micro-batches."""

import logging
import os
import signal
import time
from pathlib import Path

from botocore.client import BaseClient
from confluent_kafka import Consumer, Message

from archiver.batch import build_files, make_record
from archiver.lake import ensure_bucket, make_s3_client, write_files
from common.assignment import log_assignment
from common.healthcheck import HEARTBEAT_PATH
from common.shutdown import stop_on_sigterm
from consumer_rt.validation import parse_event

TOPIC = "transaction-events"
GROUP_ID = "archiver"
BATCH_SIZE = 500
BATCH_SECONDS = 10.0

logger = logging.getLogger("archiver")


def make_consumer(bootstrap_servers: str) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )


def read_record(msg: Message | None, counts: dict[str, int]) -> dict | None:
    """The record to buffer for a valid event, or None (nothing polled, Kafka error, invalid)."""
    if msg is None:
        return None
    if msg.error():
        logger.error("Kafka error: %s", msg.error())
        return None
    raw = msg.value() if msg.value() is not None else b""
    try:
        event = parse_event(raw)
    except ValueError as error:
        logger.warning(
            "Invalid event at %s[%d]@%d, not archived: %s",
            msg.topic(),
            msg.partition(),
            msg.offset(),
            error,
        )
        counts["invalid"] += 1
        return None
    return make_record(msg.partition(), msg.offset(), raw, event)


def batch_is_due(size: int, started: float, now: float) -> bool:
    """size = messages read since the last commit. Due when enough are pending, or the oldest waited long enough."""
    if size == 0:
        return False
    return size >= BATCH_SIZE or now - started >= BATCH_SECONDS


def flush(consumer: Consumer, client: BaseClient, bucket: str, records: list[dict]) -> None:
    """Write the batch, then commit. If the write raises, nothing is committed (at-least-once)."""
    files = build_files(records)
    write_files(client, bucket, files)
    consumer.commit(asynchronous=False)
    logger.info("Archived %d events in %d files", len(records), len(files))


def run(consumer: Consumer, client: BaseClient, bucket: str, counts: dict[str, int]) -> None:
    consumer.subscribe([TOPIC], on_assign=log_assignment)
    records: list[dict] = []
    pending = 0
    started = 0.0
    while True:
        msg = consumer.poll(1.0)
        Path(HEARTBEAT_PATH).touch()
        if msg is not None and not msg.error():
            if pending == 0:
                started = time.monotonic()
            pending += 1
        record = read_record(msg, counts)
        if record is not None:
            records.append(record)
        if batch_is_due(pending, started, time.monotonic()):
            flush(consumer, client, bucket, records)
            counts["archived"] += len(records)
            records = []
            pending = 0


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    bootstrap_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    endpoint = os.environ.get("S3_ENDPOINT", "http://localhost:8333")
    bucket = os.environ.get("S3_BUCKET", "raw-events")
    client = make_s3_client(endpoint, os.environ["S3_ACCESS_KEY"], os.environ["S3_SECRET_KEY"])
    ensure_bucket(client, bucket)
    logger.info(
        "Archiver started: kafka=%s group=%s lake=%s/%s",
        bootstrap_servers,
        GROUP_ID,
        endpoint,
        bucket,
    )

    consumer = make_consumer(bootstrap_servers)
    counts = {"archived": 0, "invalid": 0}
    signal.signal(signal.SIGTERM, stop_on_sigterm)
    try:
        run(consumer, client, bucket, counts)
    except KeyboardInterrupt:
        logger.info("Stopping; events not yet archived will be read again after restart")
    finally:
        consumer.close()
        logger.info("Final counts: %s", counts)


if __name__ == "__main__":
    main()
