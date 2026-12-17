"""Turn one PaySim CSV row into a transaction event (envelope + payload)."""

import hashlib
from datetime import UTC, datetime, timedelta

EVENT_TYPE = "transaction.created"
SCHEMA_VERSION = 1

SIMULATION_START = datetime(2026, 1, 1, tzinfo=UTC)


def make_event_id(row_index: int, seed: int) -> str:
    """PaySim has no id column, so we hash the row position and the seed.

    The same row and seed always give the same id, which makes deduplication possible.
    """
    text = f"{seed}:{row_index}"
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def step_to_event_time(step: int) -> datetime:
    """One PaySim step is one hour of simulated time."""
    return SIMULATION_START + timedelta(hours=step - 1)


def build_payload(row: dict[str, str]) -> dict:
    """Convert CSV text values to proper types. Column names stay as in PaySim."""
    return {
        "step": int(row["step"]),
        "type": row["type"],
        "amount": float(row["amount"]),
        "nameOrig": row["nameOrig"],
        "oldbalanceOrg": float(row["oldbalanceOrg"]),
        "newbalanceOrig": float(row["newbalanceOrig"]),
        "nameDest": row["nameDest"],
        "oldbalanceDest": float(row["oldbalanceDest"]),
        "newbalanceDest": float(row["newbalanceDest"]),
        "isFraud": int(row["isFraud"]),
        "isFlaggedFraud": int(row["isFlaggedFraud"]),
    }


def build_event(row: dict[str, str], row_index: int, seed: int, producer_time: datetime) -> dict:
    """Wrap the payload in the standard event envelope."""
    payload = build_payload(row)
    return {
        "event_id": make_event_id(row_index, seed),
        "event_type": EVENT_TYPE,
        "event_time": step_to_event_time(payload["step"]).isoformat(),
        "producer_time": producer_time.isoformat(),
        "schema_version": SCHEMA_VERSION,
        "payload": payload,
    }


def build_bad_event(event: dict) -> dict:
    """A copy of a valid event without payload.amount, to test the dead-letter path.

    It gets its own event_id, so it is never mistaken for the valid event it was copied from.
    """
    payload = {field: value for field, value in event["payload"].items() if field != "amount"}
    return {**event, "event_id": f"{event['event_id']}-bad", "payload": payload}
