from loader.load import LOAD_FILE, lake_files, load_file, new_files

CREDENTIALS = {"access_key": "key", "secret_key": "secret"}
FILE_A = "raw-events/date=2026-01-01/event_type=transaction.created/part-0-0-445.jsonl"
FILE_B = "raw-events/date=2026-01-01/event_type=transaction.created/part-1-0-462.jsonl"


class FakeResult:
    def __init__(self, rows: list[tuple]):
        self.result_rows = rows


class FakeClient:
    """Records queries and commands with their parameters; query() returns `rows`."""

    def __init__(self, rows: list[tuple] | None = None):
        self.rows = rows or []
        self.calls: list[tuple[str, dict]] = []

    def query(self, sql: str, parameters: dict | None = None) -> FakeResult:
        self.calls.append((sql, parameters or {}))
        return FakeResult(self.rows)

    def command(self, sql: str, parameters: dict | None = None) -> None:
        self.calls.append((sql, parameters or {}))


def test_only_files_not_in_bronze_are_new():
    assert new_files({FILE_A, FILE_B}, loaded={FILE_A}) == [FILE_B]


def test_nothing_is_new_when_everything_is_loaded():
    assert new_files({FILE_A}, loaded={FILE_A}) == []


def test_lake_files_sends_the_glob_and_credentials():
    client = FakeClient(rows=[(FILE_A,), (FILE_B,)])

    files = lake_files(client, "http://seaweedfs:8333/raw-events/**/*.jsonl", CREDENTIALS)

    assert files == {FILE_A, FILE_B}
    _, parameters = client.calls[0]
    assert parameters == {"url": "http://seaweedfs:8333/raw-events/**/*.jsonl", **CREDENTIALS}


def test_load_file_builds_the_url_from_endpoint_and_path():
    client = FakeClient()

    load_file(client, "http://seaweedfs:8333", FILE_A, CREDENTIALS)

    sql, parameters = client.calls[0]
    assert sql == LOAD_FILE
    assert parameters["url"] == f"http://seaweedfs:8333/{FILE_A}"
