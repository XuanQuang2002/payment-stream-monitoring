import os

from consumer_rt.healthcheck import is_healthy


def test_missing_heartbeat_is_unhealthy(tmp_path):
    assert is_healthy(str(tmp_path / "heartbeat"), max_age=30, now=0) is False


def test_recent_heartbeat_is_healthy(tmp_path):
    path = tmp_path / "heartbeat"
    path.touch()
    touched_at = os.path.getmtime(path)

    assert is_healthy(str(path), max_age=30, now=touched_at + 5) is True


def test_old_heartbeat_is_unhealthy(tmp_path):
    path = tmp_path / "heartbeat"
    path.touch()
    touched_at = os.path.getmtime(path)

    assert is_healthy(str(path), max_age=30, now=touched_at + 60) is False
