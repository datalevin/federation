SELECT c.position
FROM bank.transactions t
JOIN oracle.crm_customers c ON c.position = t.user_id
WHERE t.txn_id = :id;
