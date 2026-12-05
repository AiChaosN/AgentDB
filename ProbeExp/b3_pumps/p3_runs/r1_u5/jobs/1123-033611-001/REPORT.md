# U5 query compiler report (stage: quick)

## Plan
1. `$2` -> days; `reading` row range `[lower_bound_row($2), rows)` on `r_day` (binary search).
2. `contains(r_note,$1)` is evaluated once per `r_note` dictionary entry into a `bool[dict_size]`. If no entry
   matches, the result is empty and nothing is scanned. If every entry matches (or `$1` is empty), there is no per-row test.
3. `split_part(p_fw,'.',1)` is computed per `p_fw` dictionary entry. The distinct majors are sorted bytewise, so
   group id order = `fw_major` order. Then build `group[pump]`, indexed directly by the stored `r_pump` value minus a fixed offset (slot k).
4. Parallel scan over 16K-row chunks (atomic counter, at most `num_threads` threads, fewer if the range is small). Each
   chunk is filtered into a selection vector, then each thread adds into its own `count[g]` and `sum_pressure[g]` (stored domain, base
   added at the end) and sets `seen[k]=1` in its own pump array. After a spin barrier, each thread ORs the `seen` arrays over its
   slice of k and counts distinct pumps per group. Since a pump has exactly one `p_fw`, count(DISTINCT r_pump) per group
   = number of seen pumps of that group.
5. `avg = double(sum_cents) / (double(count) * 100.0)` (DuckDB's decimal AVG). Printed with `std::to_chars` (shortest
   round-trip). Sort by n DESC, then group id (= bytewise `fw_major`).

## Store facts used (each read from meta.txt at run time, PATH line on stderr)
| fact | fast path | general path |
|---|---|---|
| `r_day_sorted` (`r_day.sorted`) | binary-search the row range | scan all rows, skip blocks with zone map `zmax < $2`, test per row |
| `r_note_dict` (`enc==Dict`) | match per dictionary entry, test codes | `memmem`-style `string_view::find` on each Plain slice |
| `p_id_dense` (`dense`) | pump row = key − base | key → group via a direct array over `[r_pump.min, r_pump.max]` (if range ≤ 2^26 or ≤ 4·pumps), else sorted keys + binary search |
| `p_fw_dict` (`enc==Dict`) | majors per dictionary entry | per-row hash map |
Also checked: `r_pump.min/max` lie within `p_id.min/max` (FK); otherwise `ASSUMPTION VIOLATED`, exit 3. Per-thread `seen`
arrays are used when `K·threads ≤ 512 MB`; otherwise one shared array with relaxed atomics.
All encodings/widths are dispatched with `visit`/`visit_codes`/`visit_offsets`.

## Assumptions beyond the data document
None. (FK existence is in the contract; the range check above is just a cheap guard.)

## Timings (dev store, warm, min of 15 runs, whole process)
| params | 1 thread | 32 threads |
|---|---|---|
| `sensor 2025-01-01` (default) | 2.6 ms | 2.4 ms |
| `'' 1900-01-01` (all 6M rows) | 11.5 ms | 2.9 ms |
| `o 2024-06-01` | 9.0 ms | 2.7 ms |
Verified EXACT: default, `'' 1900-01-01`, `über 2024-06-15`, `zzz 2024-01-01`, `' ' 2100-12-31`, `o 2025-12-31`,
`valve 3 2024-03-01`, `manuel 2025-07-04`; 1- and 32-thread outputs identical.
The general paths were not exercised: the dev store takes every fast path.

## Documentation gaps
- It does not say how AVG of a DECIMAL must be rounded/computed to match exactly (I used DuckDB's `double(sum)/(count·100)`).
- The ordering of `fw_major` under DuckDB's default collation is not stated (bytewise assumed; it matched).
- There is no store variant (shuffled / plain / non-dense) to test the general paths against.
- `Store::open` maps every file of every table, even untouched columns (fixed per-process cost).
