# U1 query compiler report

## Plan
1. Turn `[$2,$3)` into a row range of `reading` by binary search on `r_day` (clamped to its min/max first).
   If `$1` is not exactly one byte, or `r_state.cnt[$1]==0`, or the range is empty, print nothing.
2. Build region ranks per site (dictionary codes, or sorted distinct strings if `s_region` is Plain), then pump → region,
   then a lookup indexed by the stored `r_pump` value → region. Build a day → month-index table over the clamped range.
3. Parallel scan over 64K-row chunks: check state byte and day, add count, power and flow into per-thread dense arrays
   indexed by (region, month). Merge, then print in (region rank, year, month) order. avg = (double)sum_cents / (cnt*100), printed with %.17g.

## Store facts used (read from meta at run time, with a PATH line for each)
- `s_region_dict`: `s_region.enc==Dict` → codes are ranks; otherwise sort the distinct strings.
- `s_id_dense`, `p_id_dense`: array-index joins; otherwise hash maps.
- `r_day_sorted`: row-range binary search; otherwise scan the whole table (the day filter is always applied per row anyway).
- `dense_groups`: groups×threads ≤ 2^24 → dense arrays; otherwise per-thread hash maps.
- `r_state` must be Char1 (otherwise exit 3). A foreign key with no parent row also exits 3 (cannot happen under the contract).
- I branch on encodings and widths with `visit`, so any width works.

## Assumptions beyond the data document
None.

## Timings (dev store, warm, minimum of 5 runs, default parameters)
1 thread: 6.6 ms; 32 threads: 2.5 ms.

## Documentation gaps
- I had to check `store.h` to see that a Char1 column's `counts` has 256 entries indexed by byte; it is also in §4.5 but easy to miss.
- The CATALOG does not say how AVG over a DECIMAL should be converted to a double to match DuckDB. I used sum/(count*100), and the checker returned EXACT.
