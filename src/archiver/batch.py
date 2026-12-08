"""Turn buffered Kafka messages into archive files for the data lake.

One file per (storage partition, Kafka partition). The storage partition is a Hive-style folder
from the event content; the file name records which Kafka partition and offsets are inside.
"""

from datetime import UTC, datetime


def partition_path(event: dict) -> str:
    """Folder for this event, e.g. date=2026-01-01/event_type=transaction.created (logical date)."""
    day = datetime.fromisoformat(event["event_time"]).astimezone(UTC).date().isoformat()
    return f"date={day}/event_type={event['event_type']}"


def make_record(partition: int, offset: int, value: bytes, event: dict) -> dict:
    """One buffered message: where it came from, where it goes, and its bytes as one line."""
    one_line = value.replace(b"\r", b" ").replace(b"\n", b" ")
    return {
        "partition": partition,
        "offset": offset,
        "path": partition_path(event),
        "value": one_line,
    }


def build_files(records: list[dict]) -> dict[str, bytes]:
    """Group records into files. Returns object key -> file content (JSON Lines)."""
    groups: dict[tuple[str, int], list[dict]] = {}
    for record in records:
        groups.setdefault((record["path"], record["partition"]), []).append(record)

    files = {}
    for (path, partition), group in groups.items():
        first = min(record["offset"] for record in group)
        last = max(record["offset"] for record in group)
        key = f"{path}/part-{partition}-{first}-{last}.jsonl"
        files[key] = b"".join(record["value"] + b"\n" for record in group)
    return files
