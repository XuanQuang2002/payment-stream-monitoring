-- Amount by step (one step = one hour of logical time), with a running total
SELECT
    step,
    min(event_time) AS hour_start,
    count() AS transactions,
    sum(amount) AS total_amount,
    sum(sum(amount)) OVER (ORDER BY step) AS running_total
FROM transactions FINAL
GROUP BY step
ORDER BY step;