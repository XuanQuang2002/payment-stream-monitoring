"""SQLite storage for the realtime consumer.

Each new event is stored and added to the summary tables in one transaction.
A duplicate event is skipped and does not change the summaries.
"""

import hashlib
import sqlite3
from datetime import UTC, datetime
from pathlib import Path

from consumer_rt.rules import find_alerts

WINDOW_SIZES_MINUTES = [1, 5]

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

CREATE_WINDOW_STATS = """
CREATE TABLE IF NOT EXISTS window_stats (
    window_minutes  INTEGER NOT NULL,
    window_start    TEXT NOT NULL,
    type            TEXT NOT NULL,
    tx_count        INTEGER NOT NULL,
    total_amount    REAL NOT NULL,
    PRIMARY KEY (window_minutes, window_start, type)
)
"""

# Running totals per account. role is "sent" (nameOrig) or "received" (nameDest)
CREATE_ACCOUNT_TOTALS = """
CREATE TABLE IF NOT EXISTS account_totals (
    account       TEXT NOT NULL,
    role          TEXT NOT NULL,
    tx_count      INTEGER NOT NULL,
    total_amount  REAL NOT NULL,
    last_seen     TEXT NOT NULL,
    PRIMARY KEY (account, role)
)
"""

CREATE_RECEIVER_STEP_COUNTS = """
CREATE TABLE IF NOT EXISTS receiver_step_counts (
    receiver  TEXT NOT NULL,
    step      INTEGER NOT NULL,
    tx_count  INTEGER NOT NULL,
    PRIMARY KEY (receiver, step)
)
"""

CREATE_ALERTS = """
CREATE TABLE IF NOT EXISTS alerts (
    alert_id    TEXT PRIMARY KEY,
    rule        TEXT NOT NULL,
    event_id    TEXT NOT NULL,
    account     TEXT NOT NULL,
    step        INTEGER NOT NULL,
    amount      REAL NOT NULL,
    alert_time  TEXT NOT NULL,
    reason      TEXT NOT NULL
)
"""

CREATE_ALERTS_INDEX = "CREATE INDEX IF NOT EXISTS alerts_by_event ON alerts (event_id)"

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

UPSERT_WINDOW = """
INSERT INTO window_stats (window_minutes, window_start, type, tx_count, total_amount)
VALUES (:window_minutes, :window_start, :type, 1, :amount)
ON CONFLICT (window_minutes, window_start, type) DO UPDATE SET
    tx_count = tx_count + 1,
    total_amount = total_amount + excluded.total_amount
"""

UPSERT_ACCOUNT = """
INSERT INTO account_totals (account, role, tx_count, total_amount, last_seen)
VALUES (:account, :role, 1, :amount, :seen)
ON CONFLICT (account, role) DO UPDATE SET
    tx_count = tx_count + 1,
    total_amount = total_amount + excluded.total_amount,
    last_seen = max(last_seen, excluded.last_seen)
"""


UPSERT_RECEIVER_COUNT = """
INSERT INTO receiver_step_counts (receiver, step, tx_count)
VALUES (:receiver, :step, 1)
ON CONFLICT (receiver, step) DO UPDATE SET tx_count = tx_count + 1
RETURNING tx_count
"""

INSERT_ALERT = """
INSERT OR IGNORE INTO alerts (alert_id, rule, event_id, account, step, amount, alert_time, reason)
VALUES (:alert_id, :rule, :event_id, :account, :step, :amount, :alert_time, :reason)
"""

SELECT_ALERTS = """
SELECT alert_id, rule, event_id, account, step, amount, alert_time, reason
FROM alerts WHERE event_id = ? ORDER BY rule
"""


def connect(db_path: str) -> sqlite3.Connection:
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA journal_mode=WAL")
    statements = (
        CREATE_TRANSACTIONS,
        CREATE_WINDOW_STATS,
        CREATE_ACCOUNT_TOTALS,
        CREATE_RECEIVER_STEP_COUNTS,
        CREATE_ALERTS,
        CREATE_ALERTS_INDEX,
    )
    for statement in statements:
        conn.execute(statement)
    return conn


def to_utc(timestamp: str) -> datetime:
    return datetime.fromisoformat(timestamp).astimezone(UTC)


def window_start(timestamp: str, minutes: int) -> str:
    """Start of the tumbling window that contains this time, e.g. 06:51:14 -> 06:50:00 for 5 minutes."""
    moment = to_utc(timestamp)
    start_minute = moment.minute - moment.minute % minutes
    return moment.replace(minute=start_minute, second=0, microsecond=0).isoformat()


def transaction_values(event: dict, processed_at: str) -> dict:
    payload = event["payload"]
    return {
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


def update_windows(conn: sqlite3.Connection, values: dict) -> None:
    for minutes in WINDOW_SIZES_MINUTES:
        window = {
            "window_minutes": minutes,
            "window_start": window_start(values["producer_time"], minutes),
            "type": values["type"],
            "amount": values["amount"],
        }
        conn.execute(UPSERT_WINDOW, window)


def update_accounts(conn: sqlite3.Connection, values: dict) -> None:
    seen = to_utc(values["producer_time"]).isoformat()
    for role, account in [("sent", values["nameOrig"]), ("received", values["nameDest"])]:
        conn.execute(
            UPSERT_ACCOUNT,
            {"account": account, "role": role, "amount": values["amount"], "seen": seen},
        )


def make_alert_id(rule: str, event_id: str) -> str:
    return hashlib.sha256(f"{rule}:{event_id}".encode()).hexdigest()


def update_receiver_count(conn: sqlite3.Connection, values: dict) -> int:
    params = {"receiver": values["nameDest"], "step": values["step"]}
    return conn.execute(UPSERT_RECEIVER_COUNT, params).fetchone()[0]


def save_alerts(conn: sqlite3.Connection, values: dict, receiver_count: int) -> None:
    for alert in find_alerts(values, receiver_count):
        row = {
            **alert,
            "alert_id": make_alert_id(alert["rule"], values["event_id"]),
            "event_id": values["event_id"],
            "step": values["step"],
            "amount": values["amount"],
            "alert_time": to_utc(values["producer_time"]).isoformat(),
        }
        conn.execute(INSERT_ALERT, row)


def insert_transaction(conn: sqlite3.Connection, event: dict, processed_at: str) -> bool:
    """Store one valid event, update the summaries and save its alerts.

    Returns True if the event was new, False if it was a duplicate.
    """
    values = transaction_values(event, processed_at)
    with conn:
        cursor = conn.execute(INSERT_TRANSACTION, values)
        is_new = cursor.rowcount == 1
        if is_new:
            update_windows(conn, values)
            update_accounts(conn, values)
            receiver_count = update_receiver_count(conn, values)
            save_alerts(conn, values, receiver_count)
    return is_new


def load_alerts(conn: sqlite3.Connection, event_id: str) -> list[dict]:
    """The stored alerts of one event, as dicts with the column names as keys."""
    cursor = conn.execute(SELECT_ALERTS, (event_id,))
    columns = [description[0] for description in cursor.description]
    return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
