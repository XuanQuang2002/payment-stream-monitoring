"""Realtime consumer: read transaction events, validate, store in SQLite, then commit the offset."""

import logging
import os
import signal
import sqlite3
from datetime import UTC, datetime
from pathlib import Path

from confluent_kafka import Consumer, Message, Producer
from prometheus_client import start_http_server

from common.assignment import log_assignment
from common.healthcheck import HEARTBEAT_PATH
from common.shutdown import stop_on_sigterm
from consumer_rt.alerts import publish_alerts
from consumer_rt.dead_letter import send_to_dead_letter
from consumer_rt.delivery import make_producer
from consumer_rt.metrics import EVENTS, LATENCY, METRICS_PORT, latency_seconds
from consumer_rt.storage import connect, insert_transaction, load_alerts
from consumer_rt.validation import parse_event

TOPIC = "transaction-events"
GROUP_ID = "consumer-rt"
PROGRESS_EVERY = 100

logger = logging.getLogger("consumer_rt")


def make_consumer(bootstrap_servers: str) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )


def store_and_alert(conn: sqlite3.Connection, producer: Producer, event: dict) -> bool:
    """Store the event, then publish its alerts. Returns True if the event was new."""
    stored_at = datetime.now(UTC)
    is_new = insert_transaction(conn, event, stored_at.isoformat())
    LATENCY.observe(latency_seconds(event["producer_time"], stored_at))
    alerts = load_alerts(conn, event["event_id"])
    publish_alerts(producer, alerts)
    if is_new:
        for alert in alerts:
            logger.warning("Alert %s on %s: %s", alert["rule"], alert["account"], alert["reason"])
    return is_new


def handle_message(conn: sqlite3.Connection, producer: Producer, msg: Message) -> str:
    """Process one message. Returns "stored", "duplicate" or "invalid"."""
    raw = msg.value() if msg.value() is not None else b""
    try:
        event = parse_event(raw)
    except ValueError as error:
        send_to_dead_letter(producer, msg, str(error))
        logger.error(
            "Invalid event at %s[%d]@%d, sent to dead-letter: %s",
            msg.topic(),
            msg.partition(),
            msg.offset(),
            error,
        )
        return "invalid"

    if store_and_alert(conn, producer, event):
        return "stored"
    logger.info("Duplicate skipped: event_id=%s", event["event_id"])
    return "duplicate"


def run(
    consumer: Consumer, conn: sqlite3.Connection, producer: Producer, counts: dict[str, int]
) -> None:
    consumer.subscribe([TOPIC], on_assign=log_assignment)
    while True:
        msg = consumer.poll(1.0)
        Path(HEARTBEAT_PATH).touch()
        if msg is None:
            continue
        if msg.error():
            logger.error("Kafka error: %s", msg.error())
            continue

        result = handle_message(conn, producer, msg)
        counts[result] += 1
        EVENTS.labels(result=result).inc()
        consumer.commit(message=msg, asynchronous=False)

        if sum(counts.values()) % PROGRESS_EVERY == 0:
            logger.info("Progress: %s", counts)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    bootstrap_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    db_path = os.environ.get("SQLITE_PATH", "state/realtime.db")
    logger.info("Consumer started: kafka=%s group=%s db=%s", bootstrap_servers, GROUP_ID, db_path)

    start_http_server(METRICS_PORT)
    consumer = make_consumer(bootstrap_servers)
    producer = make_producer(bootstrap_servers)
    conn = connect(db_path)
    counts = {"stored": 0, "duplicate": 0, "invalid": 0}
    signal.signal(signal.SIGTERM, stop_on_sigterm)
    try:
        run(consumer, conn, producer, counts)
    except KeyboardInterrupt:
        logger.info("Stopping")
    finally:
        consumer.close()
        conn.close()
        logger.info("Final counts: %s", counts)


if __name__ == "__main__":
    main()
