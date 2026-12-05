# U2 query compiler report

## Plan
1. Pump filter (50K rows): `starts_with(p_model,$1)` evaluated once per dictionary entry; `p_installed < $2`.
2. Service semi-join (parallel scan): rows with `v_kind = $4` (dictionary code) and `v_cost > $5` (compared in the stored domain)
   mark a pump as qualifying if it passed step 1. The service scan is skipped if there are no candidate pumps, the kind does not occur, or `$5 >= max(v_cost)`.
3. Reading scan (parallel, 64K-row chunks = zone-map blocks): a compact index is built per qualifying pump, keyed by the r_pump value
   (array over [r_pump.min, r_pump.max]; non-qualifying pumps go to a dummy slot). The inner loop is
   `c[press>thr ? qidx[pump] : dummy]++`, with no branches. Blocks whose `r_pressure` zmax is ≤ the threshold are skipped. The whole scan is skipped if no pump qualifies or `$3 >= max(r_pressure)`.
4. Per-thread counts are merged, then a partial sort by (count desc, p_id asc) gives the top 20.

## Store facts used (each is read from meta.txt at run time and reported as a `PATH` line)
- `p_model_dict`: p_model enc==Dict → per-code prefix table; otherwise compare the strings row by row.
- `p_id_dense`: v_pump → pump row by subtraction; otherwise a hash map from id to row.
- `v_kind_dict`: compare codes via find_code; otherwise compare strings.
- `r_pump_range_small`: r_pump max-min ≤ 2^27 → direct array; otherwise a hash map.
- Column min/max and zone maps (always present) are used only to skip work. All widths are dispatched with `visit`.
No assumptions beyond DATA_PUMPS.md. Decimal parameters are parsed exactly into cents. Dates are parsed as Y-M-D.

## Timings (dev store, warm cache, minimum of 5 runs, whole process)
- default: 1 thread 9.6 ms, 32 threads 3.7 ms
- `"" 2100-12-31 -1.00 FLUSH -1.00` (everything selected): 1 thread 6.4 ms, 32 threads 4.0 ms

## Documentation gaps
- The CATALOG does not say whether zone-map blocks always have exactly `block_rows`=65536 rows (meta allows other values). The code skips a block only when its chunk size equals `block_rows`.
- `date()` in store.h only accepts fixed-width strings; parameters are parsed with a custom parser.
