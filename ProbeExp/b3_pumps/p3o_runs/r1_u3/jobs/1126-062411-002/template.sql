-- U3: sites on two soil types: service spend since a day against anomalies (running but zero power).
-- $1 services since (DATE)   $2 $3 soil codes (one byte each)
SELECT s.s_id, s.s_name, sv.n_service, sv.cost, an.n_anom
FROM site s
JOIN (SELECT p.p_site AS site, count(*) AS n_service, sum(v.v_cost) AS cost
      FROM service v JOIN pump p ON v.v_pump = p.p_id
      WHERE v.v_day >= CAST($1 AS DATE)
      GROUP BY p.p_site) sv ON sv.site = s.s_id
JOIN (SELECT p.p_site AS site, count(*) AS n_anom
      FROM reading r JOIN pump p ON r.r_pump = p.p_id
      WHERE r.r_state = 'R' AND r.r_power = 0
      GROUP BY p.p_site) an ON an.site = s.s_id
WHERE s.s_soil IN ($2, $3)
ORDER BY an.n_anom DESC, sv.cost DESC, s.s_id
LIMIT 25;
