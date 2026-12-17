"""Reconcile: compare the 1- and 5-minute window KPIs between SQLite and ClickHouse.

Exits 0 when every closed window matches, 1 otherwise, so scripts can use it as a check.
"""

import argparse
import os
import sqlite3
import sys

from clickhouse_connect.driver.client import Client

from consumer_rt.storage import WINDOW_SIZES_MINUTES
from dashboard.queries import connect_read_only
from loader.warehouse import make_client
from reconcile.kpi import (
    NO_CUTOFF,
    Windows,
    closed_before,
    compare,
    historical_latest,
    historical_windows,
    realtime_latest,
    realtime_windows,
)


def describe(windows: Windows) -> str:
    """e.g. '23 windows, 3,000 transactions, 307,521,127.08'"""
    transactions = sum(count for count, _ in windows.values())
    amount = sum(total for _, total in windows.values())
    return f"{len(windows)} windows, {transactions:,} transactions, {amount:,.2f}"


def reconcile_size(conn: sqlite3.Connection, client: Client, minutes: int, cutoff: str) -> int:
    """Compare one window size and print the result. Returns the number of differing windows."""
    realtime = realtime_windows(conn, minutes, cutoff)
    historical = historical_windows(client, minutes, cutoff)
    differences = compare(realtime, historical)
    scope = "all windows" if cutoff == NO_CUTOFF else f"windows starting before {cutoff}"
    print(f"{minutes}-minute {scope}")
    print(f"  realtime:   {describe(realtime)}")
    print(f"  historical: {describe(historical)}")
    for difference in differences:
        print(f"  DIFFERENT {difference}")
    print("  MATCH" if not differences else f"  {len(differences)} windows differ")
    return len(differences)


def reconcile(conn: sqlite3.Connection, client: Client, all_windows: bool = False) -> int:
    """Compare every window size. Returns the total number of differing windows.

    all_windows=True also compares the newest windows. Use it only when the pipeline is drained.
    """
    latest_realtime = realtime_latest(conn)
    latest_historical = historical_latest(client)
    print(f"Latest event: realtime {latest_realtime}, historical {latest_historical}")
    differing = 0
    for minutes in WINDOW_SIZES_MINUTES:
        if all_windows:
            cutoff = NO_CUTOFF
        else:
            cutoff = closed_before(latest_realtime, latest_historical, minutes)
        differing += reconcile_size(conn, client, minutes, cutoff)
    return differing


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Compare window KPIs between SQLite and ClickHouse."
    )
    parser.add_argument(
        "--all-windows",
        action="store_true",
        help="Also compare the newest windows. Only when both consumer lags are 0 and every file is loaded.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    conn = connect_read_only(os.environ.get("SQLITE_PATH", "state/realtime.db"))
    client = make_client(
        os.environ.get("CLICKHOUSE_HOST", "localhost"),
        int(os.environ.get("CLICKHOUSE_PORT", "8123")),
        os.environ["CLICKHOUSE_USER"],
        os.environ["CLICKHOUSE_PASSWORD"],
        os.environ["CLICKHOUSE_DATABASE"],
    )
    differing = reconcile(conn, client, args.all_windows)
    sys.exit(1 if differing else 0)


if __name__ == "__main__":
    main()
