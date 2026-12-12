SELECT t.txn_id, t.user_id, s.place_key, t.mcc, t.use_chip, t.amount,
       t.is_fraud
FROM bank.transactions t
LEFT JOIN {dims}.spellings s
  ON s.source = 'processor' AND s.city = t.merchant_city
 AND s.state = t.merchant_state AND s.zip IS NOT DISTINCT FROM t.zip
 AND s.place_key IS NOT NULL
WHERE t.ts >= :lo AND t.ts < :hi AND t.use_chip IS NOT NULL;
