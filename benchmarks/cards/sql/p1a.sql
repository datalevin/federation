SELECT t.merchant_city, t.merchant_state, t.zip, count(*)
FROM bank.transactions t
WHERE t.ts >= :lo AND t.ts < :hi AND t.merchant_city IS NOT NULL
  AND t.merchant_state IS NOT NULL AND t.zip IS NOT NULL
GROUP BY 1, 2, 3;
