SELECT m.description, count(*),
       count(*) FILTER (WHERE t.is_fraud)
FROM bank.transactions t
JOIN {dims}.mccs m ON m.code = t.mcc
WHERE t.ts >= :lo AND t.ts < :hi AND m.description IS NOT NULL
GROUP BY 1
HAVING count(*) >= 1000;
