-- U2 on the denormalised table: the pump columns are in the reading row; the service semi-join stays
SELECT r_pump AS p_id, p_model, count(*) AS high_pressure
FROM wide
WHERE starts_with(p_model, $1)
  AND p_installed < CAST($2 AS DATE)
  AND r_pressure > CAST($3 AS DECIMAL(9,2))
  AND r_pump IN (SELECT v_pump FROM service WHERE v_kind = $4 AND v_cost > CAST($5 AS DECIMAL(10,2)))
GROUP BY r_pump, p_model
ORDER BY high_pressure DESC, p_id
LIMIT 20;
