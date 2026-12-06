"""Stateless alert rules: each one looks at a single transaction payload and returns True or False.

Thresholds come from a data check over the full PaySim dataset (amounts and balances only).
The isFraud label is never used here, so comparing alerts with it later is a fair test.
"""

LARGE_AMOUNT_BY_TYPE = {
    "CASH_IN": 550_000,
    "CASH_OUT": 580_000,
    "DEBIT": 50_000,
    "PAYMENT": 60_000,
    "TRANSFER": 10_000_000,
}
BALANCE_TOLERANCE = 0.01


def is_large_amount(payload: dict) -> bool:
    return payload["amount"] >= LARGE_AMOUNT_BY_TYPE[payload["type"]]


def expected_new_balance(payload: dict) -> float:
    if payload["type"] == "CASH_IN":
        return payload["oldbalanceOrg"] + payload["amount"]
    return payload["oldbalanceOrg"] - payload["amount"]


def has_balance_mismatch(payload: dict) -> bool:
    old = payload["oldbalanceOrg"]
    new = payload["newbalanceOrig"]
    if abs(new - expected_new_balance(payload)) <= BALANCE_TOLERANCE:
        return False
    balance_not_tracked = old == 0 and new == 0
    clipped_to_zero = new == 0 and payload["amount"] > old
    return not (balance_not_tracked or clipped_to_zero)
