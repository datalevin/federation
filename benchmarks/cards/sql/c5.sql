SELECT p.key, count(*)
FROM bank.transactions t
JOIN {dims}.spellings s
  ON s.source = 'processor' AND s.city = t.merchant_city
 AND s.state = t.merchant_state AND s.zip IS NOT DISTINCT FROM t.zip
JOIN {dims}.places p ON p.key = s.place_key
WHERE t.ts >= :lo AND t.ts < :hi
GROUP BY 1;
