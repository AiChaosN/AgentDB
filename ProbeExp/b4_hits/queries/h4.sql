-- H4: top pages of one counter (site) in a date range, dashboard style.
-- params: $1 = CounterID (integer), $2 = first DATE, $3 = last DATE (both inclusive)
SELECT URL, count(*) AS pageviews
FROM hits
WHERE CounterID = CAST($1 AS INTEGER)
  AND EventDate >= CAST($2 AS DATE) AND EventDate <= CAST($3 AS DATE)
  AND DontCountHits = 0 AND IsRefresh = 0 AND URL <> ''
GROUP BY URL
ORDER BY pageviews DESC, URL
LIMIT 10;
