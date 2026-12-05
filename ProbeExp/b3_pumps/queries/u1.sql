-- U1: monthly energy and flow per region for running pumps (scan + 2 joins + group by)
SELECT s.s_region, year(r.r_day) AS yr, month(r.r_day) AS mo,
       count(*) AS n_readings, sum(r.r_power) AS energy, avg(r.r_flow) AS avg_flow
FROM reading r
JOIN pump p ON r.r_pump = p.p_id
JOIN site s ON p.p_site = s.s_id
WHERE r.r_state = 'R'
  AND r.r_day >= DATE '2025-03-01' AND r.r_day < DATE '2025-09-01'
GROUP BY s.s_region, yr, mo
ORDER BY s.s_region, yr, mo;
