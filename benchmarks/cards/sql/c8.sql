SELECT k.card_brand, e.error, count(*)
FROM bank.transactions t
JOIN bank.transaction_errors e ON e.txn_id = t.txn_id
JOIN {dims}.codes u ON u.long = t.user_id AND u.system = 'registry-user'
JOIN bank.cards k ON k.user_id = u.raw AND k.card_index = t.card_index
WHERE t.ts >= :lo AND t.ts < :hi AND k.card_brand IS NOT NULL
GROUP BY 1, 2;
