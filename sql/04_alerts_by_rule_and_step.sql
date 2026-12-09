-- Alerts by rule and by time interval (step), with a totals row
SELECT
    step,
    countIf(rule = 'large_amount') AS large_amount,
    countIf(rule = 'balance_mismatch') AS balance_mismatch,
    countIf(rule = 'velocity') AS velocity,
    count() AS all_alerts
FROM alerts
GROUP BY step
WITH TOTALS
ORDER BY step;