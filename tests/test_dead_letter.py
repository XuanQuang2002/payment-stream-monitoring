import json

import pytest
from test_consumer import FakeMessage, FakeProducer

from consumer_rt.dead_letter import build_dead_letter, send_to_dead_letter


def test_dead_letter_keeps_reason_source_and_original_value():
    dead_letter = build_dead_letter(
        FakeMessage(b"not json"), "not valid JSON", "2026-12-05T00:00:00"
    )

    assert dead_letter["reason"] == "not valid JSON"
    assert dead_letter["source_topic"] == "transaction-events"
    assert dead_letter["source_offset"] == 7
    assert dead_letter["original_value"] == "not json"


def test_broken_utf8_still_fits_in_json():
    dead_letter = build_dead_letter(FakeMessage(b"\xff\xfe bad"), "not valid JSON", "t")

    json.dumps(dead_letter)
    assert dead_letter["original_value"].endswith(" bad")


def test_failed_dead_letter_write_raises():
    producer = FakeProducer(error="broker unavailable")

    with pytest.raises(RuntimeError, match="dead-letter write failed"):
        send_to_dead_letter(producer, FakeMessage(b"not json"), "not valid JSON")
