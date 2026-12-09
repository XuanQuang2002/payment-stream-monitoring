"""Load lake files into ClickHouse bronze. ClickHouse reads S3 itself; Python only picks the files."""

from clickhouse_connect.driver.client import Client

LIST_LAKE_FILES = """
SELECT DISTINCT _path
FROM s3({url:String}, {access_key:String}, {secret_key:String}, 'One')
SETTINGS use_hive_partitioning = 0
"""

LIST_LOADED_FILES = "SELECT DISTINCT source_file FROM raw_events"

LOAD_FILE = """
INSERT INTO raw_events (
    event_id, event_type, event_time, producer_time, schema_version,
    step, type, amount, nameOrig, oldbalanceOrg, newbalanceOrig,
    nameDest, oldbalanceDest, newbalanceDest, isFraud, isFlaggedFraud, source_file
)
SELECT
    event_id,
    event_type,
    parseDateTimeBestEffort(event_time, 'UTC'),
    parseDateTime64BestEffort(producer_time, 6, 'UTC'),
    schema_version,
    payload.step,
    payload.type,
    payload.amount,
    payload.nameOrig,
    payload.oldbalanceOrg,
    payload.newbalanceOrig,
    payload.nameDest,
    payload.oldbalanceDest,
    payload.newbalanceDest,
    payload.isFraud,
    payload.isFlaggedFraud,
    _path
FROM s3(
    {url:String}, {access_key:String}, {secret_key:String}, 'JSONEachRow',
    'event_id String, event_type String, event_time String, producer_time String,
     schema_version UInt8,
     payload Tuple(step UInt16, type String, amount Decimal(18, 2), nameOrig String,
                   oldbalanceOrg Decimal(18, 2), newbalanceOrig Decimal(18, 2), nameDest String,
                   oldbalanceDest Decimal(18, 2), newbalanceDest Decimal(18, 2),
                   isFraud UInt8, isFlaggedFraud UInt8)'
)
SETTINGS use_hive_partitioning = 0
"""


def lake_files(client: Client, glob_url: str, credentials: dict[str, str]) -> set[str]:
    """Paths of all lake files, e.g. raw-events/date=2026-01-01/event_type=.../part-0-0-445.jsonl."""
    result = client.query(LIST_LAKE_FILES, parameters={"url": glob_url, **credentials})
    return {row[0] for row in result.result_rows}


def loaded_files(client: Client) -> set[str]:
    """Paths already in bronze. The data itself is the record of what was loaded."""
    return {row[0] for row in client.query(LIST_LOADED_FILES).result_rows}


def new_files(lake: set[str], loaded: set[str]) -> list[str]:
    """Files in the lake but not yet in bronze, sorted so loading order is predictable."""
    return sorted(lake - loaded)


def load_file(client: Client, endpoint: str, path: str, credentials: dict[str, str]) -> None:
    """Load one file with one INSERT. _path already starts with the bucket name."""
    client.command(LOAD_FILE, parameters={"url": f"{endpoint}/{path}", **credentials})
