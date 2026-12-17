from decimal import Decimal

from test_queries import fill, make_event

from reconcile.reconcile import reconcile

# Two PAYMENTs in the 06:51 minute; the 07:10 event only moves "latest" forward,
# so both windows sizes have closed windows to compare
EVENTS = [
    make_event("a", "2026-12-03T06:51:14+00:00"),
    make_event("b", "2026-12-03T06:51:30+00:00"),
    make_event("c", "2026-12-03T07:10:00+00:00"),
]
MATCHING_ROWS = {
    1: [("2026-12-03T06:51:00+00:00", "PAYMENT", 2, Decimal("19679.28"))],
    5: [("2026-12-03T06:50:00+00:00", "PAYMENT", 2, Decimal("19679.28"))],
}

ALL_ROWS = {
    minutes: [*rows, ("2026-12-03T07:10:00+00:00", "PAYMENT", 1, Decimal("9839.64"))]
    for minutes, rows in MATCHING_ROWS.items()
}


class FakeResult:
    def __init__(self, rows: list[tuple]):
        self.result_rows = rows


class FakeClickHouse:
    """Answers the latest-time command and the window query, per window size."""

    def __init__(self, rows_by_minutes: dict[int, list[tuple]]):
        self.rows_by_minutes = rows_by_minutes

    def command(self, sql: str) -> str:
        return "2026-12-03T07:10:00+00:00"

    def query(self, sql: str, parameters: dict) -> FakeResult:
        return FakeResult(self.rows_by_minutes[parameters["minutes"]])


def test_matching_paths_give_zero_differences(tmp_path):
    conn = fill(str(tmp_path / "test.db"), EVENTS)

    assert reconcile(conn, FakeClickHouse(MATCHING_ROWS)) == 0


def test_a_window_missing_in_clickhouse_is_counted_for_each_size(tmp_path):
    conn = fill(str(tmp_path / "test.db"), EVENTS)

    assert reconcile(conn, FakeClickHouse({1: [], 5: []})) == 2


def test_all_windows_also_compares_the_newest_window(tmp_path):
    conn = fill(str(tmp_path / "test.db"), EVENTS)

    assert reconcile(conn, FakeClickHouse(ALL_ROWS), all_windows=True) == 0
    assert reconcile(conn, FakeClickHouse(MATCHING_ROWS), all_windows=True) == 2
