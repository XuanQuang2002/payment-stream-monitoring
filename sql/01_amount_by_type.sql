-- Amount by transaction type: how many, how much, average size, and share of all money moved
SELECT
    type,
    count() AS transactions,
    sum(amount) AS total_amount,
    round(avg(amount), 2) AS avg_amount,
    round(100 * total_amount / sum(total_amount) OVER (), 2) AS amount_share_pct
FROM transactions FINAL
GROUP BY type
ORDER BY total_amount DESC;