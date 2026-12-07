"""Publish alerts to the risk-alerts topic."""

import json

from confluent_kafka import Producer

from consumer_rt.delivery import produce_and_wait

ALERTS_TOPIC = "risk-alerts"


def alert_message(alert: dict) -> tuple[bytes, bytes]:
    return alert["account"].encode("utf-8"), json.dumps(alert).encode("utf-8")


def publish_alerts(producer: Producer, alerts: list[dict]) -> None:
    if not alerts:
        return
    messages = [alert_message(alert) for alert in alerts]
    produce_and_wait(producer, ALERTS_TOPIC, messages, "risk-alert")
