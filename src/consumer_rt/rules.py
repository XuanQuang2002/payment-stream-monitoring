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
VELOCITY_THRESHOLD = 10


def is_large_amount(payload: dict) -> bool:
    return payload["amount"] >= LARGE_AMOUNT_BY_TYPE[payload["type"]]


def expected_new_balance(payload: dict) -> float:
    if payload["type"] == "CASH_IN":
        return payload["oldbalanceOrg"] + payload["amount"]
    return payload["oldbalanceOrg"] - payload["amount"]


def has_balance_mismatch(payload: dict) -> bool:
    old = payload["oldbalanceOrg"]
    new = payload["newbalanceOrig"]
    difference = round(new - expected_new_balance(payload), 2)
    if abs(difference) <= BALANCE_TOLERANCE:
        return False
    balance_not_tracked = old == 0 and new == 0
    clipped_to_zero = new == 0 and payload["amount"] > old
    return not (balance_not_tracked or clipped_to_zero)


def find_alerts(payload: dict, receiver_count: int) -> list[dict]:
    """Every rule this transaction breaks, as {"rule", "account", "reason"}.

    receiver_count is how many transactions the receiver has had in this step, this one included.
    """
    alerts = []
    if is_large_amount(payload):
        limit = LARGE_AMOUNT_BY_TYPE[payload["type"]]
        reason = f"{payload['type']} amount {payload['amount']:,.2f} >= {limit:,}"
        alerts.append({"rule": "large_amount", "account": payload["nameOrig"], "reason": reason})
    if has_balance_mismatch(payload):
        expected = expected_new_balance(payload)
        reason = f"new balance {payload['newbalanceOrig']:,.2f}, expected {expected:,.2f}"
        alerts.append(
            {"rule": "balance_mismatch", "account": payload["nameOrig"], "reason": reason}
        )
    if receiver_count == VELOCITY_THRESHOLD:
        reason = f"{receiver_count} transactions to this receiver in step {payload['step']}"
        alerts.append({"rule": "velocity", "account": payload["nameDest"], "reason": reason})
    return alerts
