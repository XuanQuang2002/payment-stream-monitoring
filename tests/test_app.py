from pathlib import Path

from streamlit.testing.v1 import AppTest
from test_queries import fill, make_event

APP = str(Path(__file__).parent.parent / "src" / "dashboard" / "app.py")


def test_dashboard_shows_the_kpis_from_the_database(tmp_path, monkeypatch):
    db_path = str(tmp_path / "test.db")
    big = make_event("big", amount=60_000.0, newbalanceOrig=110136.0)
    fill(db_path, [make_event("a"), big])
    monkeypatch.setenv("SQLITE_PATH", db_path)

    app = AppTest.from_file(APP).run()

    assert not app.exception
    values = {metric.label: metric.value for metric in app.metric}
    assert values["Transactions"] == "2"
    assert values["Alerts"] == "1"


def test_dashboard_waits_when_there_is_no_database(tmp_path, monkeypatch):
    monkeypatch.setenv("SQLITE_PATH", str(tmp_path / "missing.db"))

    app = AppTest.from_file(APP).run()

    assert not app.exception
    assert "Waiting for the realtime consumer" in app.warning[0].value


def test_refresh_button_shows_new_rows(tmp_path, monkeypatch):
    db_path = str(tmp_path / "test.db")
    fill(db_path, [make_event("a")])
    monkeypatch.setenv("SQLITE_PATH", db_path)
    app = AppTest.from_file(APP).run()

    fill(db_path, [make_event("b")])
    app.button[0].click().run()

    assert not app.exception
    values = {metric.label: metric.value for metric in app.metric}
    assert values["Transactions"] == "2"


def test_show_all_windows_option(tmp_path, monkeypatch):
    db_path = str(tmp_path / "test.db")
    fill(db_path, [make_event("a")])
    monkeypatch.setenv("SQLITE_PATH", db_path)
    app = AppTest.from_file(APP).run()

    app.checkbox[0].check().run()

    assert not app.exception
    assert app.checkbox[0].value is True
