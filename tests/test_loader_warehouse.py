from loader.warehouse import create_tables


class FakeClient:
    """Records every statement sent with command()."""

    def __init__(self):
        self.commands: list[str] = []

    def command(self, sql: str) -> None:
        self.commands.append(sql)


def test_schema_is_created_in_order():
    client = FakeClient()

    create_tables(client)

    raw, silver, view = client.commands
    assert "raw_events" in raw and "MergeTree" in raw
    assert "transactions" in silver and "ReplacingMergeTree" in silver
    assert "MATERIALIZED VIEW" in view


def test_every_statement_is_safe_to_repeat():
    client = FakeClient()

    create_tables(client)

    assert all("IF NOT EXISTS" in sql for sql in client.commands)
