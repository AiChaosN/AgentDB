-- H3: search phrases that led to URLs containing a string.  params: $1 = substring of URL (1 to 20 printable ASCII
--     characters; no TAB, no backslash)
SELECT SearchPhrase, min(URL) AS first_url, count(*) AS hits
FROM hits
WHERE contains(URL, $1) AND SearchPhrase <> ''
GROUP BY SearchPhrase
ORDER BY hits DESC, SearchPhrase
LIMIT 10;
