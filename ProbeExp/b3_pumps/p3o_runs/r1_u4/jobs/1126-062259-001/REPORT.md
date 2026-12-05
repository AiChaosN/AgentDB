# U4 — per pump/day dashboard of one site

## Plan
1. Parse $1 (BIGINT) and $2/$3 (validated YYYY-MM-DD; an invalid date prints an error and exits 1, as DuckDB raises an error).
2. Scan `pump.p_site` in the stored domain. This is skipped if $1 is outside [min,max], and then the result is empty. It collects the site's pump rows, sorted by p_id value.
3. Build a key→local-index map for `r_pump` values: an int32 array over [r_pump.min, r_pump.max] (or a hash map if the range is above 2^27). No density of p_id is assumed.
4. **Fast path (`r_day.sorted`)**: binary-search the row range [lower_bound(d1), lower_bound(d2)). Split it into 32K-row chunks and run them in parallel (≤ num_threads threads). Within a chunk the rows are in day order, so the program keeps per-pump accumulators and flushes them whenever the day changes.
   **General path**: full scan with a day filter and a per-chunk hash map on (pump, day).
5. Concatenate the partial groups, sort them by (p_id, day), and merge equal keys, since a day can be split across chunks.
6. Output formats:
   - avg = (double)sum_cents / (n*100), printed with %.15g, or %.17g if that does not round-trip;
   - max pressure as an exact decimal;
   - energy as an int64 sum.

## Store facts used
- `r_day.sorted` (from meta.txt; also implied by sort_key): prints `PATH r_day_sorted=fast|general`. The general path was tested by forcing it, and it gave EXACT results.
- r_pump min/max are used only to size the lookup array. Encodings and widths are dispatched with `visit`.
- Data-document facts used: FKs are valid and there are no NULLs.

## Timings (dev store, warm, min of 5)
| parameters | 1 thread | 32 threads |
|---|---|---|
| default | 1.8 ms | 1.7 ms |
| full 2-year range, site 1 | 9.7 ms | 4.4 ms |

Checked EXACT: the default set plus 6 others (empty, nonexistent or negative site, ranges outside the data, an empty range), at both 1 and 32 threads.

## Documentation gaps
- The catalog does not say how to handle invalid or empty date parameters. DuckDB raises a conversion error in that case.
- DuckDB's exact rounding for AVG on DECIMAL is not documented. I took it to be (double)sum/(count*scale), and it matched the oracle.
