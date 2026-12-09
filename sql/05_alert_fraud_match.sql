-- Alerts vs the isFraud label (read here only, never by a rule).
-- precision = share of a rule's alerts that are fraud; recall = share of all fraud that the rule caught.
WITH (SELECT countIf(isFraud = 1) FROM transactions FINAL) AS fraud_total
SELECT
    rule,
    count() AS alerts,
    countIf(isFraud = 1) AS on_fraud,
    round(100 * on_fraud / alerts, 1) AS precision_pct,
    round(100 * on_fraud / fraud_total, 1) AS recall_pct
FROM alerts
GROUP BY rule
UNION ALL
SELECT
    'any rule',
    uniqExact(event_id),
    uniqExactIf(event_id, isFraud = 1),
    round(100 * uniqExactIf(event_id, isFraud = 1) / uniqExact(event_id), 1),
    round(100 * uniqExactIf(event_id, isFraud = 1) / fraud_total, 1)
FROM alerts;