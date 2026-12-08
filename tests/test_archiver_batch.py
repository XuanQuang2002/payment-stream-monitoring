import json
from datetime import UTC, datetime

from test_validation import ROW, valid_event

from archiver.batch import build_files, make_record, partition_path
from simulator.events import build_event

DAY_1 = "date=2026-01-01/event_type=transaction.created"
DAY_2 = "date=2026-01-02/event_type=transaction.created"


def event_in_step(step: int) -> dict:
    row = {**ROW, "step": str(step)}
    return build_event(row, row_index=0, seed=42, producer_time=datetime(2026, 12, 8, tzinfo=UTC))


def test_partition_path_uses_the_logical_date_and_event_type():
    assert partition_path(valid_event()) == DAY_1
    # Step 25 is hour 24 after the start, so the next day
    assert partition_path(event_in_step(25)) == DAY_2


def test_line_breaks_inside_a_message_are_flattened():
    pretty = b'{\n  "amount": 1\n}'

    record = make_record(0, 5, pretty, valid_event())

    assert b"\n" not in record["value"]
    assert json.loads(record["value"]) == {"amount": 1}


def test_files_are_grouped_by_storage_partition_and_kafka_partition():
    day_1, day_2 = event_in_step(1), event_in_step(25)
    records = [
        make_record(0, 5, b'{"n": 1}', day_1),
        make_record(0, 6, b'{"n": 2}', day_1),
        make_record(1, 3, b'{"n": 3}', day_1),
        make_record(0, 7, b'{"n": 4}', day_2),
    ]

    files = build_files(records)

    assert files == {
        f"{DAY_1}/part-0-5-6.jsonl": b'{"n": 1}\n{"n": 2}\n',
        f"{DAY_1}/part-1-3-3.jsonl": b'{"n": 3}\n',
        f"{DAY_2}/part-0-7-7.jsonl": b'{"n": 4}\n',
    }


def test_every_line_of_a_file_is_one_json_event():
    records = [
        make_record(0, n, json.dumps(valid_event()).encode(), valid_event()) for n in range(3)
    ]

    (content,) = build_files(records).values()

    lines = content.decode().splitlines()
    assert len(lines) == 3
    assert all(json.loads(line)["event_type"] == "transaction.created" for line in lines)
