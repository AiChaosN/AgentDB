-- H5: busiest (user, minute of the hour, search phrase) combinations.  no parameters
SELECT UserID, extract(minute FROM EventTime) AS m, SearchPhrase, count(*) AS hits
FROM hits
GROUP BY UserID, m, SearchPhrase
ORDER BY hits DESC, UserID, m, SearchPhrase
LIMIT 10;
