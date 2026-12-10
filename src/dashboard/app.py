"""Streamlit dashboard for the realtime hot path.

Reads the consumer's SQLite database read-only and refreshes the live section every few seconds.
Run locally: PYTHONPATH=src streamlit run src/dashboard/app.py
"""

import os
import sqlite3

import streamlit as st

from dashboard.queries import (
    alerts_by_rule,
    alerts_per_minute,
    connect_read_only,
    headline_numbers,
    latest_alerts,
    share_by_type,
    top_accounts,
    windows,
)

DB_PATH = os.environ.get("SQLITE_PATH", "state/realtime.db")
REFRESH_SECONDS = 5
LATEST_WINDOWS = {1: 60, 5: 12}
ALERT_MINUTES = 60


def show_headline(numbers: dict) -> None:
    latest = numbers["latest_window_start"] or "none yet"
    tiles = st.columns(4)
    tiles[0].metric("Transactions", f"{numbers['transactions']:,}")
    tiles[1].metric("Total amount", f"{numbers['amount']:,.0f}")
    tiles[2].metric("Alerts", f"{numbers['alerts']:,}")
    tiles[3].metric(
        "Transactions in latest minute",
        f"{numbers['latest_window_transactions']:,}",
        help=f"1-minute window starting {latest} (replay time, UTC)",
    )


def show_windows(conn: sqlite3.Connection) -> None:
    st.subheader("Transactions and amount per window (replay time, UTC)")
    size_column, all_column = st.columns(2)
    minutes = size_column.radio("Window size (minutes)", [1, 5], horizontal=True)
    show_all = all_column.checkbox("Show all windows", help="Off: only the latest windows")
    limit = None if show_all else LATEST_WINDOWS[minutes]
    data = windows(conn, minutes, limit)
    left, right = st.columns(2)
    left.bar_chart(
        data, x="window_start", y="transactions", x_label="Window start", y_label="Transactions"
    )
    right.bar_chart(data, x="window_start", y="amount", x_label="Window start", y_label="Amount")


def show_types_and_alerts(conn: sqlite3.Connection) -> None:
    left, right = st.columns(2)
    left.subheader("Share by type")
    left.bar_chart(
        share_by_type(conn), x="type", y="share_pct", x_label="Type", y_label="% of transactions"
    )
    right.subheader("Alerts per minute, by rule (replay time, UTC)")
    per_minute = alerts_per_minute(conn, ALERT_MINUTES)
    if per_minute.empty:
        right.info("No alerts yet.")
    else:
        right.bar_chart(per_minute, x_label="Minute", y_label="Alerts")


def show_tables(conn: sqlite3.Connection) -> None:
    by_rule, receivers, senders = st.columns(3)
    by_rule.subheader("Alerts by rule")
    by_rule.dataframe(alerts_by_rule(conn), hide_index=True)
    receivers.subheader("Top receivers")
    receivers.dataframe(top_accounts(conn, "received"), hide_index=True)
    senders.subheader("Top senders")
    senders.dataframe(top_accounts(conn, "sent"), hide_index=True)
    st.subheader("Latest alerts")
    st.dataframe(latest_alerts(conn), hide_index=True)


@st.fragment(run_every=REFRESH_SECONDS)
def live_dashboard() -> None:
    try:
        conn = connect_read_only(DB_PATH)
    except sqlite3.OperationalError:
        st.warning(f"Waiting for the realtime consumer to create {DB_PATH} ...")
        return
    try:
        numbers = headline_numbers(conn)
        show_headline(numbers)
        if numbers["transactions"] == 0:
            st.info("No transactions yet. Start the simulator to see the charts.")
            return
        show_windows(conn)
        show_types_and_alerts(conn)
        show_tables(conn)
    finally:
        conn.close()


def main() -> None:
    st.set_page_config(page_title="Payment monitoring", layout="wide")
    st.title("Payment transaction monitoring")
    st.caption(
        f"Realtime hot path, read from {DB_PATH}. Refreshes every {REFRESH_SECONDS} seconds."
    )
    st.button("Refresh now")
    live_dashboard()


if __name__ == "__main__":
    main()
