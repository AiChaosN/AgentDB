-- U1 on the denormalised table: no join
SELECT s_region, year(r_day) AS yr, month(r_day) AS mo,
       count(*) AS n_readings, sum(r_power) AS energy, avg(r_flow) AS avg_flow
FROM wide
WHERE r_state = $1
  AND r_day >= CAST($2 AS DATE) AND r_day < CAST($3 AS DATE)
GROUP BY s_region, yr, mo
ORDER BY s_region, yr, mo;
