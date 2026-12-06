import json
from datetime import UTC, datetime

import pytest

from consumer_rt.validation import parse_event
from simulator.events import build_event

ROW = {
    "step": "1",
    "type": "PAYMENT",
    "amount": "9839.64",
    "nameOrig": "C1231006815",
    "oldbalanceOrg": "170136.0",
    "newbalanceOrig": "160296.36",
    "nameDest": "M1979787155",
    "oldbalanceDest": "0.0",
    "newbalanceDest": "0.0",
    "isFraud": "0",
    "isFlaggedFraud": "0",
}


def valid_event() -> dict:
    """A fresh event exactly as the simulator builds it."""
    return build_event(ROW, row_index=0, seed=42, producer_time=datetime(2026, 12, 3, tzinfo=UTC))


def to_bytes(event: dict) -> bytes:
    return json.dumps(event).encode("utf-8")


def test_simulator_event_is_valid():
    event = parse_event(to_bytes(valid_event()))
    assert event["payload"]["nameOrig"] == "C1231006815"


def test_broken_json_is_rejected():
    with pytest.raises(ValueError, match="not valid JSON"):
        parse_event(b'{"event_id": ')


def test_json_list_is_rejected():
    with pytest.raises(ValueError, match="not a JSON object"):
        parse_event(b"[1, 2, 3]")


def test_payload_not_an_object_is_rejected():
    event = valid_event()
    event["payload"] = "not a dict"
    with pytest.raises(ValueError, match="payload is not a JSON object"):
        parse_event(to_bytes(event))


def test_missing_envelope_field_is_rejected():
    event = valid_event()
    del event["event_time"]
    with pytest.raises(ValueError, match="missing envelope fields"):
        parse_event(to_bytes(event))


def test_wrong_schema_version_is_rejected():
    event = valid_event()
    event["schema_version"] = 2
    with pytest.raises(ValueError, match="unsupported schema_version"):
        parse_event(to_bytes(event))


def test_amount_as_text_is_rejected():
    event = valid_event()
    event["payload"]["amount"] = "9839.64"
    with pytest.raises(ValueError, match="amount is not a number"):
        parse_event(to_bytes(event))


def test_unknown_type_is_rejected():
    event = valid_event()
    event["payload"]["type"] = "REFUND"
    with pytest.raises(ValueError, match="unknown transaction type"):
        parse_event(to_bytes(event))


def test_zero_amount_is_rejected():
    event = valid_event()
    event["payload"]["amount"] = 0
    with pytest.raises(ValueError, match="amount must be greater than 0"):
        parse_event(to_bytes(event))


def test_negative_balance_is_rejected():
    event = valid_event()
    event["payload"]["oldbalanceOrg"] = -1.0
    with pytest.raises(ValueError, match="must not be negative"):
        parse_event(to_bytes(event))


def test_zero_balance_is_accepted():
    event = valid_event()
    event["payload"]["oldbalanceOrg"] = 0.0
    assert parse_event(to_bytes(event))["payload"]["oldbalanceOrg"] == 0.0


def test_bad_producer_time_is_rejected():
    event = valid_event()
    event["producer_time"] = "yesterday"
    with pytest.raises(ValueError, match="producer_time is not an ISO timestamp"):
        parse_event(to_bytes(event))


def test_producer_time_without_timezone_is_rejected():
    event = valid_event()
    event["producer_time"] = "2026-12-03T06:51:14"
    with pytest.raises(ValueError, match="producer_time has no timezone"):
        parse_event(to_bytes(event))
