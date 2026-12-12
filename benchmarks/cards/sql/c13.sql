WITH placed AS (
  SELECT t.user_id, s.place_key
  FROM bank.transactions t
  JOIN oracle.crm_customers c ON c.position = t.user_id
  LEFT JOIN {dims}.spellings s
    ON s.source = 'processor' AND s.city = t.merchant_city
   AND s.state = t.merchant_state AND s.zip IS NOT DISTINCT FROM t.zip
   AND s.place_key IS NOT NULL
  WHERE t.ts >= :lo AND t.ts < :hi),
homes AS (
  SELECT DISTINCT c.position, h.place_key
  FROM oracle.crm_customers c
  JOIN {dims}.spellings h
    ON h.source = 'crm' AND h.zip = c.zipcode::text
  WHERE h.place_key IS NOT NULL)
SELECT p.user_id, count(h.place_key), count(*)
FROM placed p
LEFT JOIN homes h ON h.position = p.user_id AND h.place_key = p.place_key
GROUP BY p.user_id
HAVING count(h.place_key) > 0;
