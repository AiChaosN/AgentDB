-- H1: traffic summary for a date range.  params: $1 = first DATE, $2 = last DATE (both inclusive)
SELECT sum(AdvEngineID) AS adv, count(*) AS hits, avg(ResolutionWidth) AS avg_width, count(DISTINCT UserID) AS users
FROM hits
WHERE EventDate >= CAST($1 AS DATE) AND EventDate <= CAST($2 AS DATE);
