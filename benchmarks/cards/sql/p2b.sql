SELECT mcc, description, irs_reportable
FROM oracle.mcc_codes
WHERE description IS NOT NULL AND irs_reportable IS NOT NULL;
