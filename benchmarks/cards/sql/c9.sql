SELECT k.user_id, k.card_index
FROM bank.cards k
EXCEPT
SELECT u.raw, t.card_index
FROM bank.transactions t
JOIN {dims}.codes u ON u.long = t.user_id AND u.system = 'registry-user'
WHERE t.ts >= :lo AND t.ts < :hi;
