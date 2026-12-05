# U4: site dashboard (per pump and day): query compiler report

## Plan
1. **Lean loader.** Parse `meta.txt` with a single `read()` and mmap only the 8 files this query needs (p_id, p_site,
   r_pump, r_day, r_flow, r_pressure, r_power; plus zone maps). `store.h` supplies `Column`, `visit`,
   `lower_bound_row` and the formatters; its `Store::open` would mmap all ~70 files. The binary is statically linked
   (`-static`) to cut dynamic-loader time.
2. **Pumps of the site.** If `$1` lies outside `[p_site.min, p_site.max]`, the result is empty. Otherwise scan
   `p_site` once in the stored domain and collect `p_id.get(row)` of the matches into a sorted list (works for any
   `p_id` encoding; `Seq` makes it `base+row`).
3. **Day range.** Empty if `$2 >= $3` or the range misses `[r_day.min, r_day.max]`. If `r_day.sorted`, two binary
   searches (`lower_bound_row($2)`, `lower_bound_row($3)`) give the contiguous row range `[rb, re)`.
4. **Scan.** Split `[rb, re)` statically into `TE = min(T, ceil(rows / 2^18))` contiguous pieces (thread spawn costs
   more than it saves on small ranges). Each thread:
   - pre-faults its slice of `r_pump` (`madvise(MADV_POPULATE_READ)`; ignored if unsupported);
   - if ≤ 64 selected pumps, compares 64-byte AVX-512 vectors of stored `r_pump` codes against each selected id
     (`vpcmpeq` + mask OR, any width 1/2/4/8), otherwise tests a bitmap over `[min selected id, max selected id]`;
   - gathers `r_pump → slot`, `r_flow`, `r_pressure`, `r_power` and `r_day` for its matched rows, so the page faults
     of these random accesses also run in parallel.
5. **Order and aggregate.** Concatenating the threads in order keeps row order, which means days are non-decreasing.
   A stable counting sort by pump slot (the rank of p_id) then gives `(p_id, r_day)` order. Runs with equal keys are
   aggregated: count, Σflow cents, max pressure cents and Σpower, all exact int64.
   `avg = (long double)Σflow / (count·100)`, rounded to double (like DuckDB's decimal AVG) and printed as the
   shortest round-trip decimal (`std::to_chars`, fixed). That is the same text DuckDB/Python print. Pressure is
   printed with `format_decimal`; the energy sum is an integer.
6. **General path** (`r_day.sorted == 0`): scan the whole table and skip blocks with the `r_day` and `r_pump` zone
   maps. Filter on stored day ∈ `[$2,$3)` and pump membership (bitmap, or binary search if the id span is above
   2^32), then do a full sort by `(slot, day)`.

## Store facts relied on and how each is checked (one `PATH` line each on stderr)
| fact | check | fast path | general path |
|---|---|---|---|
| `r_day_sorted` | `r_day.sorted` from meta.txt (it is also implied by `sort_key=r_day,...`) | binary-search the row range; counting sort by slot | full scan with zone-map skipping; full sort |
| `pump_bitmap` | span of selected p_ids (clamped to `r_pump.[min,max]`) ≤ 2^32 | bitmap membership | binary search in the sorted id list |
| `pump_simd_compare` | `r_day` sorted, `r_pump.enc == For`, 1–64 selected pumps | AVX-512 compare against the ids | bitmap / binary-search loop |

Facts used without a path switch, because they are exact by the CATALOG definition: column `min`/`max`, used only to
return early on an empty result; `enc`/`width`/`base`, dispatched with `visit`; zone maps, used only to skip blocks.
If any needed column is not a numeric For/Seq column, the program prints `ASSUMPTION VIOLATED` and exits 3. The schema
makes this impossible. No PK density is assumed: `p_id` values are read, never computed from a row index.

## Assumptions beyond the data document
None about the data. Overflow: Σflow ≤ 10^10 cents/row × rows and Σpower ≤ 2^31 × rows both fit in int64 for any
plausible store (< 9·10^8 rows). Unparseable parameters (e.g. the empty string for the BIGINT/DATE parameters) print
an error and exit 2. DuckDB's cast fails in that case too, and the oracle rejects them.

## Testing
- `check.py` EXACT at 1 and 32 threads on: the default; `1 2024-01-01 2025-12-31` (whole table, 3,874 rows);
  `2000 1900-01-01 2100-12-31`; `1500 2025-12-30 2026-01-01`; and the empty cases `0 …`, `999999999999 …`,
  `$2 == $3` and `$2 > $3`.
- The general paths were tested by temporary builds that forced them: `r_day` treated as unsorted with no bitmap, and
  bitmap-only instead of SIMD compare. They were EXACT on the default, full and edge sets at 1 and 32 threads.
- Not tested: stores with other encodings or widths (no such store is available here). Those paths go through
  `visit`, so they are generic.

## Timings (dev store, warm cache, whole process, minimum of 15 runs; the machine is shared)
| parameters | 1 thread | 32 threads |
|---|---|---|
| default `1234 2025-06-01 2025-07-01` (246 K rows in range) | 0.30 ms | 0.28 ms |
| `1234 2024-09-01 2025-03-01` (6 months) | 0.69 ms | 0.42 ms |
| `1 2024-01-01 2025-12-31` (all 6 M rows, 45 pumps) | 3.33 ms | 1.34 ms |

Changes that mattered: the AVX-512 compare instead of a bitmap probe (default 0.56 → 0.30 ms), gathering inside the
threads (full range at 32 threads 2.3 → 1.9 ms), and `to_chars` instead of `snprintf("%.17g")` (−0.5 ms on 3.9 K
output rows). Rows-per-thread from 2^17 to 2^20 and populate on/off made no measurable difference.

## Documentation gaps
- The CATALOG does not say how `ndv`/`min`/`max` behave for `Seq` (implied), or whether `zmap` files exist for `Seq`
  columns (they do; I map them but only use them on the general path).
- It does not state the output convention for DOUBLE. The oracle prints the shortest round-trip form (`359.03`), while
  the task asks for "≥ 15 significant digits". I print the shortest round-trip, which is exact for the double.
- `Store::open` maps every file of every table. That is a measurable part of a sub-millisecond query, and the CATALOG
  could mention it or offer lazy per-column mapping.
- `lower_bound_row` throws when `sorted` is false, which is correct, but the CATALOG could say so.
