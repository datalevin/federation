SELECT c.state, count(*)
FROM bank.transactions t
JOIN {dims}.spellings s
  ON s.source = 'processor' AND s.city = t.merchant_city
 AND s.state = t.merchant_state AND s.zip IS NOT DISTINCT FROM t.zip
JOIN {dims}.places p ON p.key = s.place_key
JOIN oracle.crm_customers c ON c.position = t.user_id
WHERE t.ts >= :lo AND t.ts < :hi
  AND p.country <> 'United States' AND c.state IS NOT NULL
GROUP BY 1;
