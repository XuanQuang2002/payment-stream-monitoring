from decimal import Decimal

from test_queries import fill, make_event

from reconcile.kpi import closed_before, compare, historical_windows, realtime_windows

WINDOW_0650 = "2026-12-03T06:50:00+00:00"
WINDOW_0655 = "2026-12-03T06:55:00+00:00"


class FakeResult:
    def __init__(self, rows: list[tuple]):
        self.result_rows = rows


class FakeClient:
    """Returns `rows` for any query and records the parameters."""

    def __init__(self, rows: list[tuple]):
        self.rows = rows
        self.parameters: dict = {}

    def query(self, sql: str, parameters: dict) -> FakeResult:
        self.parameters = parameters
        return FakeResult(self.rows)


def test_realtime_windows_include_only_windows_before_the_cutoff(tmp_path):
    events = [
        make_event("a", "2026-12-03T06:51:14+00:00"),
        make_event("b", "2026-12-03T06:53:00+00:00"),
        make_event("c", "2026-12-03T06:56:00+00:00"),
    ]
    conn = fill(str(tmp_path / "test.db"), events)

    windows = realtime_windows(conn, minutes=5, cutoff=WINDOW_0655)

    # Two PAYMENTs of 9839.64 in 06:50; the 06:55 window is not closed yet
    assert windows == {(WINDOW_0650, "PAYMENT"): (2, 19679.28)}


def test_historical_windows_round_decimals_and_send_parameters():
    client = FakeClient(rows=[(WINDOW_0650, "PAYMENT", 2, Decimal("19679.28"))])

    windows = historical_windows(client, minutes=5, cutoff=WINDOW_0655)

    assert windows == {(WINDOW_0650, "PAYMENT"): (2, 19679.28)}
    assert client.parameters == {"minutes": 5, "cutoff": WINDOW_0655}


def test_cutoff_follows_the_path_that_is_further_behind():
    cutoff = closed_before("2026-12-03T06:58:10+00:00", "2026-12-03T06:51:14+00:00", minutes=5)

    assert cutoff == WINDOW_0650


def test_matching_windows_have_no_differences():
    windows = {(WINDOW_0650, "PAYMENT"): (2, 19679.28)}

    assert compare(windows, dict(windows)) == []


def test_missing_and_different_windows_are_reported():
    realtime = {(WINDOW_0650, "PAYMENT"): (2, 19679.28), (WINDOW_0650, "DEBIT"): (1, 5.0)}
    historical = {(WINDOW_0650, "PAYMENT"): (3, 29518.92)}

    differences = compare(realtime, historical)

    assert differences == [
        {"window_start": WINDOW_0650, "type": "DEBIT", "realtime": (1, 5.0), "historical": None},
        {
            "window_start": WINDOW_0650,
            "type": "PAYMENT",
            "realtime": (2, 19679.28),
            "historical": (3, 29518.92),
        },
    ]
