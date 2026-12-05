-- U3 on the denormalised tables: the site of a reading and of a service visit is in the row
SELECT s.s_id, s.s_name, sv.n_service, sv.cost, an.n_anom
FROM site s
JOIN (SELECT p_site AS site, count(*) AS n_service, sum(v_cost) AS cost
      FROM service_wide
      WHERE v_day >= CAST($1 AS DATE)
      GROUP BY p_site) sv ON sv.site = s.s_id
JOIN (SELECT p_site AS site, count(*) AS n_anom
      FROM wide
      WHERE r_state = 'R' AND r_power = 0
      GROUP BY p_site) an ON an.site = s.s_id
WHERE s.s_soil IN ($2, $3)
ORDER BY an.n_anom DESC, sv.cost DESC, s.s_id
LIMIT 25;
