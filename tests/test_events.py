import json
from datetime import UTC, datetime

import pytest

from consumer_rt.validation import parse_event
from simulator.events import build_bad_event, build_event, make_event_id, step_to_event_time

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
PRODUCER_TIME = datetime(2026, 12, 3, 12, 0, tzinfo=UTC)


def test_event_id_is_stable_for_same_row_and_seed():
    assert make_event_id(0, 42) == make_event_id(0, 42)
    assert make_event_id(0, 42) != make_event_id(1, 42)
    assert make_event_id(0, 42) != make_event_id(0, 7)


def test_step_maps_to_hours():
    assert step_to_event_time(1).isoformat() == "2026-01-01T00:00:00+00:00"
    assert step_to_event_time(25).isoformat() == "2026-01-02T00:00:00+00:00"


def test_build_event_has_envelope_and_typed_payload():
    event = build_event(ROW, row_index=0, seed=42, producer_time=PRODUCER_TIME)

    assert set(event) == {
        "event_id",
        "event_type",
        "event_time",
        "producer_time",
        "schema_version",
        "payload",
    }
    assert event["event_type"] == "transaction.created"
    assert event["schema_version"] == 1
    assert event["producer_time"] == "2026-12-03T12:00:00+00:00"
    assert event["payload"]["amount"] == 9839.64
    assert event["payload"]["isFraud"] == 0


def test_bad_event_is_rejected_and_the_valid_one_is_not():
    event = build_event(ROW, 0, 42, PRODUCER_TIME)

    bad = build_bad_event(event)

    assert parse_event(json.dumps(event).encode()) == event
    with pytest.raises(ValueError, match="missing payload fields: \\['amount'\\]"):
        parse_event(json.dumps(bad).encode())
    assert bad["event_id"] == f"{event['event_id']}-bad"
    assert "amount" in event["payload"]
