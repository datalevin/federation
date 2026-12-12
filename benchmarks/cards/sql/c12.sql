SELECT t.merchant_name, count(DISTINCT t.mcc)
FROM bank.transactions t
WHERE t.ts >= :lo AND t.ts < :hi
GROUP BY 1
HAVING count(DISTINCT t.mcc) > 1;
