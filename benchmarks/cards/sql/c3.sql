SELECT DISTINCT k.user_id
FROM bank.cards k
WHERE NOT EXISTS (
  SELECT 1
  FROM {dims}.codes u
  JOIN oracle.crm_customers c ON c.position = u.long
  WHERE u.raw = k.user_id AND u.system = 'registry-user');
