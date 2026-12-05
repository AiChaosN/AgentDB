-- U1: monthly energy and flow per region for readings in one pump state.
-- $1 state (one byte: R, I, F or M; any other value matches nothing)   $2 $3 day range [$2, $3)
SELECT s.s_region, year(r.r_day) AS yr, month(r.r_day) AS mo,
       count(*) AS n_readings, sum(r.r_power) AS energy, avg(r.r_flow) AS avg_flow
FROM reading r
JOIN pump p ON r.r_pump = p.p_id
JOIN site s ON p.p_site = s.s_id
WHERE r.r_state = $1
  AND r.r_day >= CAST($2 AS DATE) AND r.r_day < CAST($3 AS DATE)
GROUP BY s.s_region, yr, mo
ORDER BY s.s_region, yr, mo;
