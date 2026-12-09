"""Loader: every few seconds, load new lake files into ClickHouse bronze (silver fills itself)."""

import logging
import os
import signal
import time
from pathlib import Path

from clickhouse_connect.driver.client import Client

from common.healthcheck import HEARTBEAT_PATH
from common.shutdown import stop_on_sigterm
from loader.load import lake_files, load_file, loaded_files, new_files
from loader.warehouse import create_tables, make_client

LOAD_EVERY_SECONDS = 15

logger = logging.getLogger("loader")


def load_new_files(client: Client, endpoint: str, bucket: str, credentials: dict[str, str]) -> int:
    """Load every lake file not yet in bronze. Returns how many files were loaded."""
    lake = lake_files(client, f"{endpoint}/{bucket}/**/*.jsonl", credentials)
    todo = new_files(lake, loaded_files(client))
    for path in todo:
        load_file(client, endpoint, path, credentials)
        Path(HEARTBEAT_PATH).touch()
        logger.info("Loaded %s", path)
    return len(todo)


def run(
    client: Client, endpoint: str, bucket: str, credentials: dict[str, str], counts: dict[str, int]
) -> None:
    while True:
        loaded = load_new_files(client, endpoint, bucket, credentials)
        counts["files"] += loaded
        if loaded:
            logger.info("Cycle done: %d new files, %d since start", loaded, counts["files"])
        Path(HEARTBEAT_PATH).touch()
        time.sleep(LOAD_EVERY_SECONDS)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    endpoint = os.environ.get("S3_ENDPOINT", "http://seaweedfs:8333")
    bucket = os.environ.get("S3_BUCKET", "raw-events")
    credentials = {
        "access_key": os.environ["S3_ACCESS_KEY"],
        "secret_key": os.environ["S3_SECRET_KEY"],
    }
    client = make_client(
        os.environ.get("CLICKHOUSE_HOST", "localhost"),
        int(os.environ.get("CLICKHOUSE_PORT", "8123")),
        os.environ["CLICKHOUSE_USER"],
        os.environ["CLICKHOUSE_PASSWORD"],
        os.environ["CLICKHOUSE_DATABASE"],
    )
    create_tables(client)
    logger.info("Loader started: lake=%s/%s every %ds", endpoint, bucket, LOAD_EVERY_SECONDS)

    counts = {"files": 0}
    signal.signal(signal.SIGTERM, stop_on_sigterm)
    try:
        run(client, endpoint, bucket, credentials, counts)
    except KeyboardInterrupt:
        logger.info("Stopping")
    finally:
        logger.info("Final counts: %s", counts)


if __name__ == "__main__":
    main()
