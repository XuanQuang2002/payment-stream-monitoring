import pytest

import loader.loader
from loader.loader import load_new_files

ENDPOINT = "http://seaweedfs:8333"
CREDENTIALS = {"access_key": "key", "secret_key": "secret"}
FILE_A = "raw-events/date=2026-01-01/event_type=transaction.created/part-0-0-445.jsonl"
FILE_B = "raw-events/date=2026-01-01/event_type=transaction.created/part-1-0-462.jsonl"


class FakeResult:
    def __init__(self, rows: list[tuple]):
        self.result_rows = rows


class FakeWarehouse:
    """Answers the lake listing and the bronze listing; records which file URLs were loaded."""

    def __init__(self, lake: set[str], loaded: set[str]):
        self.lake = lake
        self.loaded = loaded
        self.loaded_urls: list[str] = []

    def query(self, sql: str, parameters: dict | None = None) -> FakeResult:
        paths = self.lake if "s3(" in sql else self.loaded
        return FakeResult([(path,) for path in sorted(paths)])

    def command(self, sql: str, parameters: dict) -> None:
        self.loaded_urls.append(parameters["url"])


@pytest.fixture(autouse=True)
def heartbeat_in_tmp(tmp_path, monkeypatch):
    # Keep the test from touching the real heartbeat file
    monkeypatch.setattr(loader.loader, "HEARTBEAT_PATH", str(tmp_path / "heartbeat"))


def test_only_new_files_are_loaded():
    warehouse = FakeWarehouse(lake={FILE_A, FILE_B}, loaded={FILE_A})

    count = load_new_files(warehouse, ENDPOINT, "raw-events", CREDENTIALS)

    assert count == 1
    assert warehouse.loaded_urls == [f"{ENDPOINT}/{FILE_B}"]


def test_nothing_is_loaded_when_bronze_is_up_to_date():
    warehouse = FakeWarehouse(lake={FILE_A}, loaded={FILE_A})

    assert load_new_files(warehouse, ENDPOINT, "raw-events", CREDENTIALS) == 0
    assert warehouse.loaded_urls == []
