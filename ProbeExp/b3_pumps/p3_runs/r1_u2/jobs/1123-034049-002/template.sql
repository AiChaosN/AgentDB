-- U2: pumps of one model line, installed before a day, that had an expensive service of one kind:
--     who sees the most readings above a pressure threshold?
-- $1 model prefix (the model starts with these bytes; may be empty)   $2 installed before (DATE)
-- $3 pressure threshold (DECIMAL)   $4 service kind   $5 cost threshold (DECIMAL)
SELECT p.p_id, p.p_model, count(*) AS high_pressure
FROM reading r
JOIN pump p ON r.r_pump = p.p_id
WHERE starts_with(p.p_model, $1)
  AND p.p_installed < CAST($2 AS DATE)
  AND r.r_pressure > CAST($3 AS DECIMAL(9,2))
  AND p.p_id IN (SELECT v_pump FROM service WHERE v_kind = $4 AND v_cost > CAST($5 AS DECIMAL(10,2)))
GROUP BY p.p_id, p.p_model
ORDER BY high_pressure DESC, p.p_id
LIMIT 20;
