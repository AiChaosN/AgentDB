-- U4: dashboard of one site: per pump and day in a day range, the number of readings, mean flow, peak pressure, energy.
-- $1 site id (BIGINT; a site that does not exist gives an empty result)   $2 $3 day range [$2, $3)
SELECT p.p_id, r.r_day, count(*) AS n, avg(r.r_flow) AS avg_flow, max(r.r_pressure) AS peak_pressure,
       sum(r.r_power) AS energy
FROM reading r
JOIN pump p ON r.r_pump = p.p_id
WHERE p.p_site = CAST($1 AS BIGINT)
  AND r.r_day >= CAST($2 AS DATE) AND r.r_day < CAST($3 AS DATE)
GROUP BY p.p_id, r.r_day
ORDER BY p.p_id, r.r_day;
