SELECT c.position, c.num_credit_cards, count(*)
FROM bank.cards k
JOIN {dims}.codes u ON u.raw = k.user_id AND u.system = 'registry-user'
JOIN oracle.crm_customers c ON c.position = u.long
GROUP BY c.position, c.num_credit_cards
HAVING count(*) <> c.num_credit_cards;
