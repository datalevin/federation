SELECT t.merchant_city, count(*)
FROM bank.transactions t
WHERE t.ts >= :lo AND t.ts < :hi
  AND t.merchant_city IS NOT NULL AND t.merchant_state IS NULL
GROUP BY 1;
