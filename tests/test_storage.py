import pytest

from consumer_rt.storage import connect, insert_transaction, make_alert_id, window_start

EVENT = {
    "event_id": "abc123",
    "event_type": "transaction.created",
    "event_time": "2026-01-01T00:00:00+00:00",
    "producer_time": "2026-12-03T06:51:14+00:00",
    "schema_version": 1,
    "payload": {
        "step": 1,
        "type": "PAYMENT",
        "amount": 9839.64,
        "nameOrig": "C1231006815",
        "oldbalanceOrg": 170136.0,
        "newbalanceOrig": 160296.36,
        "nameDest": "M1979787155",
        "oldbalanceDest": 0.0,
        "newbalanceDest": 0.0,
        "isFraud": 0,
        "isFlaggedFraud": 0,
    },
}
PROCESSED_AT = "2026-12-03T06:51:15+00:00"


def count_rows(conn) -> int:
    return conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0]


def test_new_event_is_stored(tmp_path):
    conn = connect(str(tmp_path / "test.db"))

    assert insert_transaction(conn, EVENT, PROCESSED_AT) is True

    row = conn.execute("SELECT nameOrig, amount, processed_at FROM transactions").fetchone()
    assert row == ("C1231006815", 9839.64, PROCESSED_AT)


def test_duplicate_event_is_ignored(tmp_path):
    conn = connect(str(tmp_path / "test.db"))

    insert_transaction(conn, EVENT, PROCESSED_AT)
    second = insert_transaction(conn, EVENT, PROCESSED_AT)

    assert second is False
    assert count_rows(conn) == 1


def test_fraud_label_is_not_stored(tmp_path):
    conn = connect(str(tmp_path / "test.db"))

    columns = [row[1] for row in conn.execute("PRAGMA table_info(transactions)")]

    assert "isFraud" not in columns
    assert "isFlaggedFraud" not in columns


def test_window_start_rounds_down_to_the_window():
    assert window_start("2026-12-03T06:51:14+00:00", 1) == "2026-12-03T06:51:00+00:00"
    assert window_start("2026-12-03T06:51:14+00:00", 5) == "2026-12-03T06:50:00+00:00"
    # Another timezone is converted to UTC first, so every event uses the same clock
    assert window_start("2026-12-03T13:51:14+07:00", 1) == "2026-12-03T06:51:00+00:00"


def test_new_event_updates_windows_and_accounts(tmp_path):
    conn = connect(str(tmp_path / "test.db"))

    insert_transaction(conn, EVENT, PROCESSED_AT)

    windows = conn.execute(
        "SELECT window_minutes, window_start, type, tx_count, total_amount"
        " FROM window_stats ORDER BY window_minutes"
    ).fetchall()
    assert windows == [
        (1, "2026-12-03T06:51:00+00:00", "PAYMENT", 1, 9839.64),
        (5, "2026-12-03T06:50:00+00:00", "PAYMENT", 1, 9839.64),
    ]
    accounts = conn.execute(
        "SELECT account, role, tx_count, total_amount FROM account_totals ORDER BY role"
    ).fetchall()
    assert accounts == [
        ("M1979787155", "received", 1, 9839.64),
        ("C1231006815", "sent", 1, 9839.64),
    ]


def test_duplicate_does_not_change_the_summaries(tmp_path):
    conn = connect(str(tmp_path / "test.db"))

    insert_transaction(conn, EVENT, PROCESSED_AT)
    insert_transaction(conn, EVENT, PROCESSED_AT)

    window_counts = [row[0] for row in conn.execute("SELECT tx_count FROM window_stats")]
    account_counts = [row[0] for row in conn.execute("SELECT tx_count FROM account_totals")]
    assert window_counts == [1, 1]
    assert account_counts == [1, 1]


def test_two_events_in_the_same_window_add_up(tmp_path):
    conn = connect(str(tmp_path / "test.db"))
    second = {**EVENT, "event_id": "def456"}

    insert_transaction(conn, EVENT, PROCESSED_AT)
    insert_transaction(conn, second, PROCESSED_AT)

    row = conn.execute(
        "SELECT tx_count, total_amount FROM window_stats WHERE window_minutes = 1"
    ).fetchone()
    assert row[0] == 2
    assert row[1] == pytest.approx(2 * 9839.64)
    received = conn.execute(
        "SELECT tx_count FROM account_totals WHERE role = 'received'"
    ).fetchone()
    assert received == (2,)


def event_number(number: int) -> dict:
    """A copy of EVENT with its own event_id: same receiver, same step."""
    return {**EVENT, "event_id": f"event-{number}"}


def test_tenth_transaction_to_a_receiver_raises_one_velocity_alert(tmp_path):
    conn = connect(str(tmp_path / "test.db"))

    for number in range(11):
        insert_transaction(conn, event_number(number), PROCESSED_AT)

    alerts = conn.execute("SELECT rule, account, event_id FROM alerts").fetchall()
    assert alerts == [("velocity", "M1979787155", "event-9")]
    count = conn.execute("SELECT tx_count FROM receiver_step_counts").fetchone()
    assert count == (11,)


def test_duplicates_do_not_move_the_velocity_count(tmp_path):
    conn = connect(str(tmp_path / "test.db"))

    for number in range(9):
        insert_transaction(conn, event_number(number), PROCESSED_AT)
    for _ in range(5):
        insert_transaction(conn, event_number(0), PROCESSED_AT)

    count = conn.execute("SELECT tx_count FROM receiver_step_counts").fetchone()
    assert count == (9,)
    assert conn.execute("SELECT COUNT(*) FROM alerts").fetchone() == (0,)


def test_alert_is_stored_with_a_stable_id(tmp_path):
    conn = connect(str(tmp_path / "test.db"))
    # 60,000 is large for a payment; the balances still add up, so only one rule fires
    payload = {**EVENT["payload"], "amount": 60_000.0, "newbalanceOrig": 110136.0}
    big = {**EVENT, "event_id": "big", "payload": payload}

    insert_transaction(conn, big, PROCESSED_AT)

    row = conn.execute("SELECT alert_id, rule, account, alert_time FROM alerts").fetchone()
    assert row == (
        make_alert_id("large_amount", "big"),
        "large_amount",
        "C1231006815",
        "2026-12-03T06:51:14+00:00",
    )
