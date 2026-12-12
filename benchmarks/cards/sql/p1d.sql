SELECT DISTINCT city, state, zipcode
FROM oracle.crm_customers
WHERE city IS NOT NULL AND state IS NOT NULL AND zipcode IS NOT NULL;
