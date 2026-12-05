"""SQLite storage for the realtime consumer. Writes are idempotent by event_id."""

import sqlite3
from pathlib import Path

CREATE_TRANSACTIONS = """
CREATE TABLE IF NOT EXISTS transactions (
    event_id        TEXT PRIMARY KEY,
    event_time      TEXT NOT NULL,
    producer_time   TEXT NOT NULL,
    processed_at    TEXT NOT NULL,
    step            INTEGER NOT NULL,
    type            TEXT NOT NULL,
    amount          REAL NOT NULL,
    nameOrig        TEXT NOT NULL,
    oldbalanceOrg   REAL NOT NULL,
    newbalanceOrig  REAL NOT NULL,
    nameDest        TEXT NOT NULL,
    oldbalanceDest  REAL NOT NULL,
    newbalanceDest  REAL NOT NULL
)
"""

# OR IGNORE: if this event_id is already stored, skip the row instead of failing
INSERT_TRANSACTION = """
INSERT OR IGNORE INTO transactions (
    event_id, event_time, producer_time, processed_at,
    step, type, amount, nameOrig, oldbalanceOrg, newbalanceOrig,
    nameDest, oldbalanceDest, newbalanceDest
) VALUES (
    :event_id, :event_time, :producer_time, :processed_at,
    :step, :type, :amount, :nameOrig, :oldbalanceOrg, :newbalanceOrig,
    :nameDest, :oldbalanceDest, :newbalanceDest
)
"""


def connect(db_path: str) -> sqlite3.Connection:
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute(CREATE_TRANSACTIONS)
    return conn


def insert_transaction(conn: sqlite3.Connection, event: dict, processed_at: str) -> bool:
    """Store one valid event. Returns True if it was new, False if it was a duplicate."""
    payload = event["payload"]
    values = {
        "event_id": event["event_id"],
        "event_time": event["event_time"],
        "producer_time": event["producer_time"],
        "processed_at": processed_at,
        "step": payload["step"],
        "type": payload["type"],
        "amount": payload["amount"],
        "nameOrig": payload["nameOrig"],
        "oldbalanceOrg": payload["oldbalanceOrg"],
        "newbalanceOrig": payload["newbalanceOrig"],
        "nameDest": payload["nameDest"],
        "oldbalanceDest": payload["oldbalanceDest"],
        "newbalanceDest": payload["newbalanceDest"],
    }
    with conn:
        cursor = conn.execute(INSERT_TRANSACTION, values)
    return cursor.rowcount == 1
