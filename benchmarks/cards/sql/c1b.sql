SELECT DISTINCT s.place_key
FROM oracle.crm_customers c
JOIN {dims}.spellings s ON s.source = 'crm' AND s.zip = c.zipcode::text
WHERE c.position = :u AND s.place_key IS NOT NULL;
