import sqlite3
from pathlib import Path

import pytest
from test_storage import EVENT, PROCESSED_AT

from consumer_rt.storage import connect, insert_transaction
from dashboard.queries import (
    alerts_by_rule,
    alerts_per_minute,
    connect_read_only,
    headline_numbers,
    share_by_type,
    top_accounts,
    windows,
)


def make_event(
    event_id: str, producer_time: str = EVENT["producer_time"], **changes: object
) -> dict:
    """A copy of EVENT with its own id, and optionally another time or payload values."""
    payload = {**EVENT["payload"], **changes}
    return {**EVENT, "event_id": event_id, "producer_time": producer_time, "payload": payload}


def fill(db_path: str, events: list[dict]) -> sqlite3.Connection:
    """Write events the way the consumer does, then open the database like the dashboard."""
    writer = connect(db_path)
    for event in events:
        insert_transaction(writer, event, PROCESSED_AT)
    writer.close()
    return connect_read_only(db_path)


def test_read_only_connection_refuses_writes(tmp_path):
    conn = fill(str(tmp_path / "test.db"), [])

    with pytest.raises(sqlite3.OperationalError, match="readonly"):
        conn.execute("DELETE FROM transactions")


def test_empty_database_gives_zeros(tmp_path):
    conn = fill(str(tmp_path / "test.db"), [])

    numbers = headline_numbers(conn)

    assert numbers["transactions"] == 0
    assert numbers["alerts"] == 0
    assert numbers["latest_window_start"] is None


def test_headline_numbers(tmp_path):
    # The second event is large for a payment, so it raises one alert
    big = make_event("big", amount=60_000.0, newbalanceOrig=110136.0)
    conn = fill(str(tmp_path / "test.db"), [make_event("a"), big])

    numbers = headline_numbers(conn)

    assert numbers["transactions"] == 2
    assert numbers["amount"] == pytest.approx(9839.64 + 60_000.0)
    assert numbers["alerts"] == 1
    assert numbers["latest_window_transactions"] == 2


def test_windows_returns_the_latest_in_time_order(tmp_path):
    events = [
        make_event("a", "2026-12-03T06:51:14+00:00"),
        make_event("b", "2026-12-03T06:52:10+00:00"),
        make_event("c", "2026-12-03T06:53:05+00:00"),
    ]
    conn = fill(str(tmp_path / "test.db"), events)

    latest_two = windows(conn, minutes=1, limit=2)

    assert latest_two["window_start"].tolist() == [
        "2026-12-03T06:52:00+00:00",
        "2026-12-03T06:53:00+00:00",
    ]
    assert latest_two["transactions"].tolist() == [1, 1]


def test_windows_without_limit_returns_all(tmp_path):
    events = [
        make_event("a", "2026-12-03T06:51:14+00:00"),
        make_event("b", "2026-12-03T06:52:10+00:00"),
        make_event("c", "2026-12-03T06:53:05+00:00"),
    ]
    conn = fill(str(tmp_path / "test.db"), events)

    all_windows = windows(conn, minutes=1)

    assert len(all_windows) == 3


def test_share_by_type(tmp_path):
    events = [make_event(f"p{n}") for n in range(3)] + [make_event("t", type="TRANSFER")]
    conn = fill(str(tmp_path / "test.db"), events)

    share = share_by_type(conn)

    assert share["type"].tolist() == ["PAYMENT", "TRANSFER"]
    assert share["share_pct"].tolist() == [75.0, 25.0]


def test_top_receivers_are_sorted_by_amount(tmp_path):
    events = [make_event("a"), make_event("b"), make_event("c", nameDest="M000")]
    conn = fill(str(tmp_path / "test.db"), events)

    top = top_accounts(conn, "received")

    assert top["account"].tolist() == ["M1979787155", "M000"]
    assert top["transactions"].tolist() == [2, 1]


def test_alert_counts_by_rule_and_per_minute(tmp_path):
    big = make_event("big", amount=60_000.0, newbalanceOrig=110136.0)
    conn = fill(str(tmp_path / "test.db"), [big])

    assert alerts_by_rule(conn).values.tolist() == [["large_amount", 1]]
    per_minute = alerts_per_minute(conn, limit=60)
    assert per_minute.index.tolist() == ["2026-12-03T06:51"]
    assert per_minute["large_amount"].tolist() == [1]


def test_reads_a_wal_database_without_its_side_files(tmp_path):
    """Like a backup copy, or a database whose writer has stopped: no -wal or -shm file next to it."""
    db_path = tmp_path / "test.db"
    writer = connect(str(db_path))
    insert_transaction(writer, make_event("a"), PROCESSED_AT)
    # Move everything from the -wal file into the main file, so deleting the side files loses nothing
    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    writer.close()
    for suffix in ("-wal", "-shm"):
        Path(f"{db_path}{suffix}").unlink(missing_ok=True)

    conn = connect_read_only(str(db_path))

    assert headline_numbers(conn)["transactions"] == 1
