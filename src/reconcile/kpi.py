"""Compare the window KPIs (transactions and amount per window and type) between the two paths."""

import sqlite3

from clickhouse_connect.driver.client import Client

from consumer_rt.storage import to_utc, window_start

Windows = dict[tuple[str, str], tuple[int, float]]

REALTIME_WINDOWS = """
SELECT window_start, type, tx_count, total_amount
FROM window_stats
WHERE window_minutes = ? AND window_start < ?
"""

REALTIME_LATEST = (
    "SELECT COALESCE(MAX(producer_time), '1970-01-01T00:00:00+00:00') FROM transactions"
)

HISTORICAL_WINDOWS = """
WITH first_seen AS (
    SELECT event_id, min(producer_time) AS producer_time, any(type) AS type, any(amount) AS amount
    FROM raw_events
    GROUP BY event_id
)
SELECT
    formatDateTime(
        toStartOfInterval(producer_time, toIntervalMinute({minutes:UInt8})), '%Y-%m-%dT%H:%i:00+00:00'
    ) AS window_start,
    type,
    count() AS tx_count,
    sum(amount) AS total_amount
FROM first_seen
WHERE window_start < {cutoff:String}
GROUP BY window_start, type
"""

HISTORICAL_LATEST = (
    "SELECT formatDateTime(max(producer_time), '%Y-%m-%dT%H:%i:%S+00:00') FROM raw_events"
)

NO_CUTOFF = "9999-12-31T00:00:00+00:00"


def realtime_latest(conn: sqlite3.Connection) -> str:
    return conn.execute(REALTIME_LATEST).fetchone()[0]


def historical_latest(client: Client) -> str:
    return client.command(HISTORICAL_LATEST)


def closed_before(latest_realtime: str, latest_historical: str, minutes: int) -> str:
    """Start of the newest window that may still be open in either path. Compare only before it."""
    earliest = min(to_utc(latest_realtime), to_utc(latest_historical))
    return window_start(earliest.isoformat(), minutes)


def realtime_windows(conn: sqlite3.Connection, minutes: int, cutoff: str) -> Windows:
    rows = conn.execute(REALTIME_WINDOWS, (minutes, cutoff)).fetchall()
    return {(start, type_): (count, round(total, 2)) for start, type_, count, total in rows}


def historical_windows(client: Client, minutes: int, cutoff: str) -> Windows:
    parameters = {"minutes": minutes, "cutoff": cutoff}
    rows = client.query(HISTORICAL_WINDOWS, parameters=parameters).result_rows
    return {(start, type_): (count, round(float(total), 2)) for start, type_, count, total in rows}


def compare(realtime: Windows, historical: Windows) -> list[dict]:
    """Every (window, type) where the paths disagree, including ones only one path has."""
    differences = []
    for key in sorted(realtime.keys() | historical.keys()):
        if realtime.get(key) != historical.get(key):
            start, type_ = key
            differences.append(
                {
                    "window_start": start,
                    "type": type_,
                    "realtime": realtime.get(key),
                    "historical": historical.get(key),
                }
            )
    return differences
