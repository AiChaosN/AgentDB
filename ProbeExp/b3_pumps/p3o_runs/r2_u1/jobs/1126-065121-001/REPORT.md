# U1 — query compiler report

## Plan
1. Build `region code -> name` from the `s_region` dictionary (sorted ⇒ code order = ORDER BY order). If it is not
   Dict: fall back to a std::map over the distinct strings.
2. Build `pump value -> region code` as an array over `[r_pump.min, r_pump.max]`, built from p_id/p_site/s_id. If
   s_id is not dense, use a hash for site lookup. If the r_pump span is above 2^28, use a hash.
3. Binary-search `[lo, hi)` on `r_day` for `[$2, $3)`, split it at month starts (also binary search), and cut it into
   32K-row pieces. Each piece has one (year, month), so the hot loop only groups by region: a state byte test, one array
   lookup, then count, power and flow sums kept in the stored domain (base added back at the end).
4. Pieces are handed out with an atomic counter (`parallel_for`). Partial results are merged in a `std::map` keyed by
   (region, month), which gives the ORDER BY order.
5. `avg(r_flow)` = (long double)sum_cents / (count*100), printed with `%.17g`. `sum(r_power)` uses int128.
   A `$1` longer or shorter than 1 byte, a state byte with `counts[b]==0`, or `$2 >= $3` gives an empty result without
   scanning.

## Store facts used (each read at run time; the program prints a PATH line)
- `s_region_dict`: `s_region.enc == Dict` (the dictionary is sorted). Otherwise a std::map is built.
- `s_id_dense`: `s_id.dense` ⇒ site row = id − base. Otherwise a hash map.
- `r_pump_span_small`: `r_pump.max − r_pump.min < 2^28` ⇒ direct array. Otherwise a hash map.
- `r_day_sorted`: `reading.sort_key[0]=="r_day" && r_day.sorted` ⇒ binary search plus month split. Otherwise a full scan
  with a per-row date filter and a month lookup table. This general path was tested by forcing it: EXACT.
- `r_state.enc == Char1` (CHAR(1) per the catalog) and `.cnt`: otherwise `ASSUMPTION VIOLATED`, exit 3.
- FK integrity (from the data document) is still checked: a dangling r_pump/p_site gives exit 3.

## Results (dev store)
EXACT for the default and for 6 others: all states, full range, edge dates 1900/2100, state X, inverted range,
one day, and a range across a year boundary. Best wall time: 32 threads ≈ 2.2 ms, 1 thread ≈ 4.9 ms.

## Documentation gaps
- The catalog does not say whether CHAR(1) is always stored as Char1, or whether any other encoding is possible.
- How DuckDB computes AVG(DECIMAL) as a double (rounding) is not stated. I used long double sum/(count*100).
