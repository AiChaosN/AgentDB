# U4 — query compiler report (stage quick)

## Plan
1. Scan `pump.p_site` (in the stored domain) to find the pumps of site $1, collecting their `p_id`s (sorted → local index k).
   A site id outside [p_site.min, p_site.max] (e.g. 0, 999999999999) gives an empty result without scanning.
2. If `r_day.sorted`: binary search the row range [lower_bound($2), lower_bound($3)) of `reading`; else scan all rows.
3. Membership of `r_pump` in the site's pumps: direct `int32` index array over [r_pump.min, r_pump.max] when that range
   is < 2^26, else a hash map.
4. Chunks of 64K rows run in parallel (threads only when the range has ≥256K rows per thread); each chunk records the hits,
   then gathers day/flow/pressure/power only for hit rows (with the day filter re-checked) into a per-thread hash
   map keyed by (k, day). Merge the maps, sort by (p_id, day), print. avg = sum_cents / (cnt*100) as a double, printed with %.17g;
   the sum of power is kept in __int128 (HUGEINT).

## Store facts used (read from meta.txt at run time)
- `r_day.sorted` → binary-searched row range (`PATH r_day_sorted=fast|general`; general = full scan with filter).
- `p_id.sorted` → pump ids already come out in order (`PATH p_id_sorted=fast|general`; general = sort them).
- `r_pump` min/max range small → direct array (`PATH r_pump_range_small=fast|general`; general = hash map).
- Encodings/widths are always dispatched through `visit`/`get`; no width is assumed.
No assumptions beyond DATA_PUMPS.md (FKs valid, so pumps exist only for sites that exist).

## Timings (dev store, warm, min of 7)
- default (1234, June 2025): 1.1 ms @32 threads, 1.2 ms @1 thread.
- site 1, all days: 3.9 ms @32, 6.2 ms @1.

## Documentation notes
- CATALOG doesn't say what result type DuckDB uses (AVG(DECIMAL) → DOUBLE, SUM(INTEGER) → HUGEINT); I got this from the oracle.
- The empty-string parameter case isn't defined for a BIGINT/DATE parameter (the oracle fails on it too); the program prints an error and exits 2.
