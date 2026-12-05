-- U5 on the denormalised table: the firmware major version is a stored column
SELECT fw_major, count(*) AS n, count(DISTINCT r_pump) AS pumps,
       avg(r_pressure) AS avg_pressure
FROM wide
WHERE contains(r_note, $1) AND r_day >= CAST($2 AS DATE)
GROUP BY fw_major
ORDER BY n DESC, fw_major;
