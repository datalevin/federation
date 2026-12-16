SELECT t.txn_id
FROM bank.transactions t
WHERE t.ts >= :lo AND t.ts < :hi
  AND t.merchant_city IS NOT NULL AND t.merchant_state IS NOT NULL
  AND t.zip IS NOT NULL
  AND NOT EXISTS (
    SELECT 1 FROM {dims}.spellings s
    WHERE s.source = 'processor' AND s.city = t.merchant_city
      AND s.state = t.merchant_state AND s.zip = t.zip);
