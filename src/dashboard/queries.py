"""Read-only queries for the dashboard. Each one reads a summary table the consumer keeps up to date."""

import sqlite3

import pandas as pd

TOTALS = """
SELECT COALESCE(SUM(tx_count), 0), COALESCE(SUM(total_amount), 0)
FROM window_stats WHERE window_minutes = 1
"""

LATEST_WINDOW = """
SELECT window_start, SUM(tx_count) FROM window_stats
WHERE window_minutes = 1 GROUP BY window_start ORDER BY window_start DESC LIMIT 1
"""

WINDOWS = """
SELECT * FROM (
    SELECT window_start, SUM(tx_count) AS transactions, SUM(total_amount) AS amount
    FROM window_stats WHERE window_minutes = ?
    GROUP BY window_start ORDER BY window_start DESC LIMIT ?
) ORDER BY window_start
"""

SHARE_BY_TYPE = """
SELECT type, SUM(tx_count) AS transactions, SUM(total_amount) AS amount,
       ROUND(100.0 * SUM(tx_count)
             / (SELECT SUM(tx_count) FROM window_stats WHERE window_minutes = 1), 1) AS share_pct
FROM window_stats WHERE window_minutes = 1
GROUP BY type ORDER BY transactions DESC
"""

TOP_ACCOUNTS = """
SELECT account, tx_count AS transactions, total_amount AS amount, last_seen
FROM account_totals WHERE role = ? ORDER BY total_amount DESC LIMIT ?
"""

ALERTS_BY_RULE = "SELECT rule, COUNT(*) AS alerts FROM alerts GROUP BY rule ORDER BY alerts DESC"

ALERTS_PER_MINUTE = """
SELECT substr(alert_time, 1, 16) AS minute, rule, COUNT(*) AS alerts
FROM alerts
WHERE substr(alert_time, 1, 16) IN (
    SELECT DISTINCT substr(alert_time, 1, 16) FROM alerts ORDER BY 1 DESC LIMIT ?
)
GROUP BY minute, rule ORDER BY minute
"""

LATEST_ALERTS = """
SELECT alert_time, rule, account, amount, reason
FROM alerts ORDER BY alert_time DESC LIMIT ?
"""


def connect_read_only(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(f"file:{db_path}?mode=rw", uri=True)
    conn.execute("PRAGMA query_only = ON")
    return conn


def headline_numbers(conn: sqlite3.Connection) -> dict:
    transactions, amount = conn.execute(TOTALS).fetchone()
    alerts = conn.execute("SELECT COUNT(*) FROM alerts").fetchone()[0]
    latest = conn.execute(LATEST_WINDOW).fetchone()
    return {
        "transactions": transactions,
        "amount": amount,
        "alerts": alerts,
        "latest_window_start": latest[0] if latest else None,
        "latest_window_transactions": latest[1] if latest else 0,
    }


def windows(conn: sqlite3.Connection, minutes: int, limit: int | None = None) -> pd.DataFrame:
    """The latest `limit` windows of this size, oldest first. limit=None returns all windows."""
    sql_limit = -1 if limit is None else limit
    return pd.read_sql_query(WINDOWS, conn, params=(minutes, sql_limit))


def share_by_type(conn: sqlite3.Connection) -> pd.DataFrame:
    return pd.read_sql_query(SHARE_BY_TYPE, conn)


def top_accounts(conn: sqlite3.Connection, role: str, limit: int = 10) -> pd.DataFrame:
    """role is "sent" or "received"."""
    return pd.read_sql_query(TOP_ACCOUNTS, conn, params=(role, limit))


def alerts_by_rule(conn: sqlite3.Connection) -> pd.DataFrame:
    return pd.read_sql_query(ALERTS_BY_RULE, conn)


def alerts_per_minute(conn: sqlite3.Connection, limit: int) -> pd.DataFrame:
    """One row per minute and one column per rule (wide format), ready for a stacked bar chart."""
    long = pd.read_sql_query(ALERTS_PER_MINUTE, conn, params=(limit,))
    return long.pivot(index="minute", columns="rule", values="alerts").fillna(0)


def latest_alerts(conn: sqlite3.Connection, limit: int = 20) -> pd.DataFrame:
    return pd.read_sql_query(LATEST_ALERTS, conn, params=(limit,))
