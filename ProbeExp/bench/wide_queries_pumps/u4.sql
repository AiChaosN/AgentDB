-- U4 on the denormalised table: the site is a column of the reading row
SELECT r_pump AS p_id, r_day, count(*) AS n, avg(r_flow) AS avg_flow, max(r_pressure) AS peak_pressure,
       sum(r_power) AS energy
FROM wide
WHERE p_site = CAST($1 AS BIGINT)
  AND r_day >= CAST($2 AS DATE) AND r_day < CAST($3 AS DATE)
GROUP BY r_pump, r_day
ORDER BY p_id, r_day;
