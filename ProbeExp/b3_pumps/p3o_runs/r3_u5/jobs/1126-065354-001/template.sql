-- U5: readings whose note contains a text, since a day, by firmware major version:
--     readings, distinct pumps, mean pressure.
-- $1 text (byte-wise substring of r_note, case-sensitive; the empty text matches every note)   $2 since (DATE)
SELECT split_part(p.p_fw, '.', 1) AS fw_major, count(*) AS n, count(DISTINCT r.r_pump) AS pumps,
       avg(r.r_pressure) AS avg_pressure
FROM reading r
JOIN pump p ON r.r_pump = p.p_id
WHERE contains(r.r_note, $1) AND r.r_day >= CAST($2 AS DATE)
GROUP BY fw_major
ORDER BY n DESC, fw_major;
