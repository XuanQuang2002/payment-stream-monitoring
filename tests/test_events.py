from datetime import UTC, datetime

from simulator.events import build_event, make_event_id, step_to_event_time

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
