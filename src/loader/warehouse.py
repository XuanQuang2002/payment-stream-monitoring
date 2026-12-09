"""ClickHouse connection and schema: bronze raw_events, silver transactions, and the view between."""

import clickhouse_connect
from clickhouse_connect.driver.client import Client

COLUMNS = """
    event_id        String,
    event_type      LowCardinality(String),
    event_time      DateTime('UTC'),
    producer_time   DateTime64(6, 'UTC'),
    schema_version  UInt8,
    step            UInt16,
    type            LowCardinality(String),
    amount          Decimal(18, 2),
    nameOrig        String,
    oldbalanceOrg   Decimal(18, 2),
    newbalanceOrig  Decimal(18, 2),
    nameDest        String,
    oldbalanceDest  Decimal(18, 2),
    newbalanceDest  Decimal(18, 2),
    isFraud         UInt8,
    isFlaggedFraud  UInt8,
    source_file     String,
    loaded_at       DateTime('UTC') DEFAULT now()
"""

CREATE_RAW_EVENTS = f"""
CREATE TABLE IF NOT EXISTS raw_events ({COLUMNS})
ENGINE = MergeTree
ORDER BY (source_file, event_id)
"""

CREATE_TRANSACTIONS = f"""
CREATE TABLE IF NOT EXISTS transactions ({COLUMNS})
ENGINE = ReplacingMergeTree
ORDER BY event_id
"""

CREATE_RAW_TO_TRANSACTIONS = """
CREATE MATERIALIZED VIEW IF NOT EXISTS raw_to_transactions TO transactions
AS SELECT * FROM raw_events
"""

SCHEMA = [CREATE_RAW_EVENTS, CREATE_TRANSACTIONS, CREATE_RAW_TO_TRANSACTIONS]


def make_client(host: str, port: int, username: str, password: str, database: str) -> Client:
    return clickhouse_connect.get_client(
        host=host, port=port, username=username, password=password, database=database
    )


def create_tables(client: Client) -> None:
    """Create the schema. Safe to run on every start (IF NOT EXISTS)."""
    for statement in SCHEMA:
        client.command(statement)
