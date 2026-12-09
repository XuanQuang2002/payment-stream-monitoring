from consumer_rt.rules import (
    LARGE_AMOUNT_BY_TYPE,
    find_alerts,
    has_balance_mismatch,
    is_large_amount,
)
from consumer_rt.validation import KNOWN_TYPES


def payment(**changes: object) -> dict:
    """The first PaySim row, whose balances add up. Each test changes only what it needs."""
    payload = {
        "step": 1,
        "type": "PAYMENT",
        "amount": 9839.64,
        "nameOrig": "C1231006815",
        "oldbalanceOrg": 170136.0,
        "newbalanceOrig": 160296.36,
        "nameDest": "M1979787155",
    }
    payload.update(changes)
    return payload


def test_every_known_type_has_a_threshold():
    assert set(LARGE_AMOUNT_BY_TYPE) == KNOWN_TYPES


def test_large_amount_uses_the_threshold_of_the_type():
    assert is_large_amount(payment(amount=59_999.99)) is False
    assert is_large_amount(payment(amount=60_000.0)) is True
    # The same amount is normal for a transfer
    assert is_large_amount(payment(type="TRANSFER", amount=60_000.0)) is False


def test_balances_that_add_up_are_not_a_mismatch():
    assert has_balance_mismatch(payment()) is False
    # Half a cent off is rounding, not a mismatch
    assert has_balance_mismatch(payment(newbalanceOrig=160296.365)) is False


def test_one_cent_rounding_is_not_a_mismatch():
    # A real PaySim row. In floats the difference is 0.010000000009..., just above the tolerance
    row = payment(amount=2599.46, oldbalanceOrg=874042.26, newbalanceOrig=871442.79)
    assert has_balance_mismatch(row) is False


def test_cash_in_adds_to_the_sender_balance():
    cash_in = payment(type="CASH_IN", amount=100.0, oldbalanceOrg=50.0, newbalanceOrig=150.0)
    assert has_balance_mismatch(cash_in) is False


def test_balances_that_do_not_add_up_are_a_mismatch():
    assert has_balance_mismatch(payment(newbalanceOrig=150_000.0)) is True


def test_known_paysim_artefacts_are_not_a_mismatch():
    both_zero = payment(oldbalanceOrg=0.0, newbalanceOrig=0.0)
    clipped = payment(amount=500.0, oldbalanceOrg=200.0, newbalanceOrig=0.0)
    assert has_balance_mismatch(both_zero) is False
    assert has_balance_mismatch(clipped) is False


def test_find_alerts_lists_every_rule_that_fires():
    risky = payment(amount=60_000.0, newbalanceOrig=170136.0)

    alerts = find_alerts(risky, receiver_count=10)

    assert [(alert["rule"], alert["account"]) for alert in alerts] == [
        ("large_amount", "C1231006815"),
        ("balance_mismatch", "C1231006815"),
        ("velocity", "M1979787155"),
    ]


def test_velocity_fires_only_when_the_count_reaches_the_threshold():
    assert find_alerts(payment(), receiver_count=9) == []
    assert find_alerts(payment(), receiver_count=11) == []
    assert [alert["rule"] for alert in find_alerts(payment(), receiver_count=10)] == ["velocity"]
