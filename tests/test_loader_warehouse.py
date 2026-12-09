from consumer_rt.rules import LARGE_AMOUNT_BY_TYPE, VELOCITY_THRESHOLD
from loader.warehouse import CREATE_ALERTS, create_tables


class FakeClient:
    """Records every statement sent with command()."""

    def __init__(self):
        self.commands: list[str] = []

    def command(self, sql: str) -> None:
        self.commands.append(sql)


def test_schema_is_created_in_order():
    client = FakeClient()

    create_tables(client)

    raw, silver, copy_view, alerts = client.commands
    assert "raw_events" in raw and "MergeTree" in raw
    assert "transactions" in silver and "ReplacingMergeTree" in silver
    assert "MATERIALIZED VIEW" in copy_view
    assert "VIEW alerts" in alerts


def test_every_statement_is_safe_to_repeat():
    client = FakeClient()

    create_tables(client)

    assert all("IF NOT EXISTS" in sql or "OR REPLACE" in sql for sql in client.commands)


def test_alert_thresholds_come_from_the_python_rules():
    for type_, limit in LARGE_AMOUNT_BY_TYPE.items():
        assert f"'{type_}', {limit}" in CREATE_ALERTS
    assert f"receiver_count = {VELOCITY_THRESHOLD}" in CREATE_ALERTS


def test_no_alert_rule_reads_the_fraud_label():
    # isFraud may be selected for the report, but never used in a condition
    for clause in CREATE_ALERTS.split("WHERE")[1:]:
        condition = clause.split("UNION ALL")[0]
        assert "isFraud" not in condition
