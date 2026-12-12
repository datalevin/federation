SELECT t.merchant_city, t.merchant_state, count(*)
FROM bank.transactions t
WHERE t.ts >= :lo AND t.ts < :hi AND t.merchant_city IS NOT NULL
  AND t.merchant_state IS NOT NULL AND t.zip IS NULL
GROUP BY 1, 2;
