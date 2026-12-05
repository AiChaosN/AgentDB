# U4 query compiler report

## Plan
1. Scan `pump` (p_site) and collect the p_id values of the requested site, sorted (this gives the ORDER BY p_id order).
   Empty site, empty or inverted day range, or a range outside [r_day.min, r_day.max] → empty output.
2. Clamp [$2,$3) to [r_day.min, r_day.max]. If `reading` is sorted by r_day, binary-search the row slice.
3. Lookup table over the stored r_pump domain [r_pump.min, r_pump.max] → local pump index (or -1).
4. Scan the slice in 64K-row chunks: phase 1 finds matching rows (via the LUT), phase 2 computes the group key
   (local_pump * ndays + day offset), then each measure column is gathered just for the matching rows (one `visit` per
   column, so every encoding width works).
5. Groups go into a dense array (np × ndays). With several threads the slice is split at day boundaries, so threads write
   to separate cells of one shared array. Output is written in key order = (p_id, day).
6. Output: avg = (double)sum_cents / count / 100 printed with %.17g; max pressure printed as an exact decimal; the
   sums are int64.

## Store facts used (checked at run time; PATH lines on stderr)
- `reading_sorted_by_day`: `sort_key[0]=="r_day" && r_day.sorted`. Fast path: binary search for the row range.
  General path: scan every row and filter on day.
- `r_pump_lut`: r_pump.max - r_pump.min < 2^27 → array LUT. General path: hash map.
- `dense_groups`: np*ndays ≤ 2^24, with day-partitioned threads (sorted) or one thread. General path: per-thread dense
  arrays if they are small enough, otherwise collect (key, values) records, sort them and reduce.
  This keeps memory bounded even if one site owns every pump.
- Not dependent on p_id being dense/Seq (I use p_id values only). I rely on the FK guarantee only to the extent that
  r_pump values lie inside [r_pump.min, r_pump.max] (true by definition).
Every path was tested on the dev store by forcing it with a temporary build. All were EXACT.

## Assumptions beyond the data document
None.

## Timings (dev store, warm cache, minimum of 5 runs, whole process)
- default (1234, June 2025): 1.7 ms at T=1, 1.6 ms at T=32
- site 1, full two years: 6.2 ms at T=1, 3.9 ms at T=32

## Documentation notes
- The catalog does not say how a DuckDB AVG of a DECIMAL is rounded. sum/count/100 in double matched.
- Empty string / non-numeric parameters are not specified for this template. The program exits with code 2 and a
  "bad parameter" message.
