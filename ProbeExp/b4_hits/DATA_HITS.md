# Data document — web analytics hits (the contract between the data and generated code)

This document is the *only* statement of what generated programs may rely on. Everything under "Guaranteed" holds for
every dataset the programs will ever be run on. Anything you merely *observe* in a particular file is not part of the contract.

## Files
A dataset is a directory `<dataset>/csv/` with one file, `hits.tsv`: one row per page view recorded by a web analytics
service. Files range from hundreds of MB to tens of GB.

## Schema (one table, 105 columns; column order = field order in the file)
```
hits (
  WatchID BIGINT, JavaEnable SMALLINT, Title VARCHAR, GoodEvent SMALLINT,
  EventTime TIMESTAMP, EventDate DATE, CounterID INTEGER, ClientIP INTEGER,
  RegionID INTEGER, UserID BIGINT, CounterClass SMALLINT, OS SMALLINT,
  UserAgent SMALLINT, URL VARCHAR, Referer VARCHAR, IsRefresh SMALLINT,
  RefererCategoryID SMALLINT, RefererRegionID INTEGER, URLCategoryID SMALLINT, URLRegionID INTEGER,
  ResolutionWidth SMALLINT, ResolutionHeight SMALLINT, ResolutionDepth SMALLINT, FlashMajor SMALLINT,
  FlashMinor SMALLINT, FlashMinor2 VARCHAR, NetMajor SMALLINT, NetMinor SMALLINT,
  UserAgentMajor SMALLINT, UserAgentMinor VARCHAR, CookieEnable SMALLINT, JavascriptEnable SMALLINT,
  IsMobile SMALLINT, MobilePhone SMALLINT, MobilePhoneModel VARCHAR, Params VARCHAR,
  IPNetworkID INTEGER, TraficSourceID SMALLINT, SearchEngineID SMALLINT, SearchPhrase VARCHAR,
  AdvEngineID SMALLINT, IsArtifical SMALLINT, WindowClientWidth SMALLINT, WindowClientHeight SMALLINT,
  ClientTimeZone SMALLINT, ClientEventTime BIGINT, SilverlightVersion1 SMALLINT, SilverlightVersion2 SMALLINT,
  SilverlightVersion3 INTEGER, SilverlightVersion4 SMALLINT, PageCharset VARCHAR, CodeVersion INTEGER,
  IsLink SMALLINT, IsDownload SMALLINT, IsNotBounce SMALLINT, FUniqID BIGINT,
  OriginalURL VARCHAR, HID INTEGER, IsOldCounter SMALLINT, IsEvent SMALLINT,
  IsParameter SMALLINT, DontCountHits SMALLINT, WithHash SMALLINT, HitColor VARCHAR,
  LocalEventTime BIGINT, Age SMALLINT, Sex SMALLINT, Income SMALLINT,
  Interests SMALLINT, Robotness SMALLINT, RemoteIP INTEGER, WindowName INTEGER,
  OpenerName INTEGER, HistoryLength SMALLINT, BrowserLanguage VARCHAR, BrowserCountry VARCHAR,
  SocialNetwork VARCHAR, SocialAction VARCHAR, HTTPError SMALLINT, SendTiming INTEGER,
  DNSTiming INTEGER, ConnectTiming INTEGER, ResponseStartTiming INTEGER, ResponseEndTiming INTEGER,
  FetchTiming INTEGER, SocialSourceNetworkID SMALLINT, SocialSourcePage VARCHAR, ParamPrice BIGINT,
  ParamOrderID VARCHAR, ParamCurrency VARCHAR, ParamCurrencyID SMALLINT, OpenstatServiceName VARCHAR,
  OpenstatCampaignID VARCHAR, OpenstatAdID VARCHAR, OpenstatSourceID VARCHAR, UTMSource VARCHAR,
  UTMMedium VARCHAR, UTMCampaign VARCHAR, UTMContent VARCHAR, UTMTerm VARCHAR,
  FromTag VARCHAR, HasGCLID SMALLINT, RefererHash BIGINT, URLHash BIGINT,
  CLID INTEGER
)
```
There is no declared key: rows may repeat and no column is unique.

## Guaranteed
**Logical**
- There are no NULLs. Integer values fit their declared type (SMALLINT 16-bit, INTEGER 32-bit, BIGINT 64-bit, all signed)
  and may be negative.
- `VARCHAR` values are **byte strings** of any length (many are empty; URLs of several KB occur). They are usually UTF-8
  (often Cyrillic) but **need not be valid UTF-8**, and they may contain any byte, including TAB, newline, `|`, quotes and backslash.
  String comparison, ordering and substring search are byte-wise.
- `EventDate` is a valid Gregorian date with a 4-digit year; `EventTime` is a valid timestamp with second resolution.
  The two are independent columns (do not derive one from the other).

**Format**
- One row per line; every line (including the last) ends with a single `\n`; no header; no blank lines.
- Fields are separated by a TAB character; no trailing delimiter; no quoting.
- Inside a `VARCHAR` field three bytes are escaped with a backslash: backslash is written `\\`, TAB is written `\t`,
  newline is written `\n`. No other escape sequences occur; every other byte stands for itself.
- Integers: optional `-`, then decimal digits only. `DATE`: `YYYY-MM-DD`. `TIMESTAMP`: `YYYY-MM-DD HH:MM:SS`.

## Not guaranteed (do not rely on these without a runtime check)
- **Row order.** The file is not guaranteed to be sorted or clustered on anything.
- **Data distribution.** Row counts, value ranges, the number of distinct values, which strings occur, string lengths,
  correlations between columns (for example between `EventDate` and `EventTime`, or between `CounterID` and `URL`).
