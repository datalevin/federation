SELECT DISTINCT t.merchant_name, t.mcc
FROM bank.transactions t
WHERE t.ts >= :lo AND t.ts < :hi;
