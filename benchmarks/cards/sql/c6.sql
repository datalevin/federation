SELECT t.user_id, sum(t.amount), c.yearly_income
FROM bank.transactions t
JOIN oracle.crm_customers c ON c.position = t.user_id
WHERE t.ts >= :lo AND t.ts < :hi AND c.yearly_income IS NOT NULL
GROUP BY t.user_id, c.yearly_income
ORDER BY sum(t.amount)::double precision / c.yearly_income DESC, t.user_id
LIMIT 20;
