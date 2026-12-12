SELECT DISTINCT c.position
FROM oracle.crm_customers c
JOIN bank.transactions t ON t.user_id = c.position
WHERE c.fico_score < 600 AND t.is_fraud AND t.ts >= :lo AND t.ts < :hi;
