SELECT t.mcc, count(*)
FROM bank.transactions t
WHERE t.ts >= :lo AND t.ts < :hi
GROUP BY 1;
