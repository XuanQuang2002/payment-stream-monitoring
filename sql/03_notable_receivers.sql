-- Notable accounts: receivers with the most incoming transactions, and their busiest single step.
-- Receivers, because in PaySim almost every sender appears only once.
SELECT
    nameDest AS account,
    count() AS transactions,
    uniqExact(step) AS steps,
    max(per_step) AS most_in_one_step,
    sum(amount) AS total_received
FROM
(
    SELECT nameDest, step, amount, count() OVER (PARTITION BY nameDest, step) AS per_step
    FROM transactions FINAL
)
GROUP BY account
ORDER BY transactions DESC, total_received DESC
LIMIT 10;