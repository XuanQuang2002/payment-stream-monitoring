"""ClickHouse connection and schema: bronze, silver, the view between them, and the alerts view."""

import clickhouse_connect
from clickhouse_connect.driver.client import Client

from consumer_rt.rules import BALANCE_TOLERANCE, LARGE_AMOUNT_BY_TYPE, VELOCITY_THRESHOLD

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


def large_amount_map() -> str:
    """The per-type thresholds from rules.py as a ClickHouse map, e.g. map('CASH_IN', 550000, ...)."""
    pairs = ", ".join(f"'{type_}', {limit}" for type_, limit in LARGE_AMOUNT_BY_TYPE.items())
    return f"map({pairs})"


CREATE_ALERTS = f"""
CREATE OR REPLACE VIEW alerts AS
WITH tx AS (
    SELECT
        *,
        if(type = 'CASH_IN', oldbalanceOrg + amount, oldbalanceOrg - amount) AS expected_balance,
        -- Arrival order inside each (receiver, step): the 10th one carries the velocity alert
        row_number() OVER (PARTITION BY nameDest, step ORDER BY producer_time, event_id)
            AS receiver_count
    FROM transactions FINAL
)
SELECT 'large_amount' AS rule, event_id, nameOrig AS account, step, amount, isFraud
FROM tx
WHERE amount >= {large_amount_map()}[type]
UNION ALL
SELECT 'balance_mismatch', event_id, nameOrig, step, amount, isFraud
FROM tx
WHERE abs(newbalanceOrig - expected_balance) > toDecimal64('{BALANCE_TOLERANCE}', 2)
  AND NOT (oldbalanceOrg = 0 AND newbalanceOrig = 0)
  AND NOT (newbalanceOrig = 0 AND amount > oldbalanceOrg)
UNION ALL
SELECT 'velocity', event_id, nameDest, step, amount, isFraud
FROM tx
WHERE receiver_count = {VELOCITY_THRESHOLD}
"""

SCHEMA = [CREATE_RAW_EVENTS, CREATE_TRANSACTIONS, CREATE_RAW_TO_TRANSACTIONS, CREATE_ALERTS]


def make_client(host: str, port: int, username: str, password: str, database: str) -> Client:
    return clickhouse_connect.get_client(
        host=host, port=port, username=username, password=password, database=database
    )


def create_tables(client: Client) -> None:
    """Create the schema. Safe to run on every start (IF NOT EXISTS)."""
    for statement in SCHEMA:
        client.command(statement)
