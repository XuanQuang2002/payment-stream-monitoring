from simulator.replay import event_key, is_bad_turn, read_rows, report_delivery

CSV_TEXT = "step,type,amount\n1,PAYMENT,10.0\n1,TRANSFER,20.0\n2,CASH_OUT,30.0\n"


class FakeMessage:
    """Stands in for a Kafka Message: report_delivery only calls key()."""

    def key(self) -> bytes:
        return b"C123"


def test_read_rows_stops_at_limit(tmp_path):
    path = tmp_path / "sample.csv"
    path.write_text(CSV_TEXT)

    rows = list(read_rows(str(path), limit=2))

    assert [row_index for row_index, _ in rows] == [0, 1]
    assert rows[1][1]["type"] == "TRANSFER"


def test_read_rows_without_limit_reads_all_rows(tmp_path):
    path = tmp_path / "sample.csv"
    path.write_text(CSV_TEXT)

    rows = list(read_rows(str(path), limit=None))

    assert len(rows) == 3


def test_event_key_is_source_account():
    event = {"payload": {"nameOrig": "C1231006815"}}
    assert event_key(event) == b"C1231006815"


def test_report_delivery_counts_ok_and_failed():
    stats = {"ok": 0, "failed": 0}

    report_delivery(None, FakeMessage(), stats)
    report_delivery("broker unavailable", FakeMessage(), stats)

    assert stats == {"ok": 1, "failed": 1}


def test_is_bad_turn_every_third_event():
    turns = [is_bad_turn(sent, 3) for sent in range(1, 10)]

    assert turns == [False, False, True, False, False, True, False, False, True]
    assert not is_bad_turn(3, None)
