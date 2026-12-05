-- U2: old HX pumps with an expensive repair: who sees the most high-pressure readings? (semi-join + join + top-k)
SELECT p.p_id, p.p_model, count(*) AS high_pressure
FROM reading r
JOIN pump p ON r.r_pump = p.p_id
WHERE p.p_model LIKE 'HX-%'
  AND p.p_installed < DATE '2016-01-01'
  AND r.r_pressure > 420.00
  AND p.p_id IN (SELECT v_pump FROM service WHERE v_kind = 'REPAIR' AND v_cost > 2000.00)
GROUP BY p.p_id, p.p_model
ORDER BY high_pressure DESC, p.p_id
LIMIT 20;
