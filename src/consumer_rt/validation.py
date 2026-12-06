"""Check that a raw Kafka message is a valid transaction event.

parse_event() returns the event dict, or raises ValueError with a short reason.
The reason goes into the dead-letter message, so it must be readable.
"""

import json
from datetime import datetime

EVENT_TYPE = "transaction.created"
SCHEMA_VERSION = 1
ENVELOPE_FIELDS = [
    "event_id",
    "event_type",
    "event_time",
    "producer_time",
    "schema_version",
    "payload",
]
TIME_FIELDS = ["event_time", "producer_time"]
TEXT_FIELDS = ["type", "nameOrig", "nameDest"]
NUMBER_FIELDS = [
    "step",
    "amount",
    "oldbalanceOrg",
    "newbalanceOrig",
    "oldbalanceDest",
    "newbalanceDest",
]
KNOWN_TYPES = {"PAYMENT", "TRANSFER", "CASH_OUT", "DEBIT", "CASH_IN"}


def parse_event(raw: bytes) -> dict:
    event = decode_json(raw)
    check_envelope(event)
    check_times(event)
    check_payload(event["payload"])
    return event


def decode_json(raw: bytes) -> dict:
    try:
        event = json.loads(raw)
    except ValueError as error:
        raise ValueError(f"not valid JSON: {error}") from error
    if not isinstance(event, dict):
        raise ValueError("event is not a JSON object")  # noqa: TRY004
    return event


def check_envelope(event: dict) -> None:
    missing = [field for field in ENVELOPE_FIELDS if field not in event]
    if missing:
        raise ValueError(f"missing envelope fields: {missing}")
    if event["event_type"] != EVENT_TYPE:
        raise ValueError(f"unknown event_type: {event['event_type']}")
    if event["schema_version"] != SCHEMA_VERSION:
        raise ValueError(f"unsupported schema_version: {event['schema_version']}")
    if not isinstance(event["payload"], dict):
        raise ValueError("payload is not a JSON object")  # noqa: TRY004


def check_payload(payload: dict) -> None:
    missing = [field for field in TEXT_FIELDS + NUMBER_FIELDS if field not in payload]
    if missing:
        raise ValueError(f"missing payload fields: {missing}")
    for field in NUMBER_FIELDS:
        if not is_number(payload[field]):
            raise ValueError(f"{field} is not a number: {payload[field]!r}")
    if payload["type"] not in KNOWN_TYPES:
        raise ValueError(f"unknown transaction type: {payload['type']}")
    if payload["amount"] <= 0:
        raise ValueError(f"amount must be greater than 0: {payload['amount']}")
    if payload["oldbalanceOrg"] < 0:
        raise ValueError(f"oldbalanceOrg must not be negative: {payload['oldbalanceOrg']}")


def is_number(value: object) -> bool:
    # In Python, True and False count as ints (True == 1), so reject them explicitly
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def check_times(event: dict) -> None:
    for field in TIME_FIELDS:
        moment = parse_timestamp(field, event[field])
        if moment.tzinfo is None:
            raise ValueError(f"{field} has no timezone: {event[field]!r}")


def parse_timestamp(field: str, value: object) -> datetime:
    if not isinstance(value, str):
        raise ValueError(f"{field} is not text: {value!r}")  # noqa: TRY004 (consumer catches ValueError)
    try:
        return datetime.fromisoformat(value)
    except ValueError as error:
        raise ValueError(f"{field} is not an ISO timestamp: {value!r}") from error
