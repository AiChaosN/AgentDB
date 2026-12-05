-- U3: sites on clay or peat: recent service spend vs. anomalies (running but zero power) (two aggregates joined)
SELECT s.s_id, s.s_name, sv.n_service, sv.cost, an.n_anom
FROM site s
JOIN (SELECT p.p_site AS site, count(*) AS n_service, sum(v.v_cost) AS cost
      FROM service v JOIN pump p ON v.v_pump = p.p_id
      WHERE v.v_day >= DATE '2025-01-01'
      GROUP BY p.p_site) sv ON sv.site = s.s_id
JOIN (SELECT p.p_site AS site, count(*) AS n_anom
      FROM reading r JOIN pump p ON r.r_pump = p.p_id
      WHERE r.r_state = 'R' AND r.r_power = 0
      GROUP BY p.p_site) an ON an.site = s.s_id
WHERE s.s_soil IN ('C', 'P')
ORDER BY an.n_anom DESC, sv.cost DESC, s.s_id
LIMIT 25;
