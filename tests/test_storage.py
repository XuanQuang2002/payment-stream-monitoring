from consumer_rt.storage import connect, insert_transaction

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
