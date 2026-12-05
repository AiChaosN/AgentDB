-- H2: most popular search phrases of one search engine, by distinct users.  params: $1 = SearchEngineID (integer)
SELECT SearchPhrase, count(DISTINCT UserID) AS users, count(*) AS hits
FROM hits
WHERE SearchPhrase <> '' AND SearchEngineID = CAST($1 AS SMALLINT)
GROUP BY SearchPhrase
ORDER BY users DESC, hits DESC, SearchPhrase
LIMIT 10;
