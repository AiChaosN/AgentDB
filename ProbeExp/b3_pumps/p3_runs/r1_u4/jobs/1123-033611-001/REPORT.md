# U4 (dc50364b80db): query compiler report, stage `quick`

## Plan
1. Parse `$1` as int64 (strict `strtoll`) and `$2`/`$3` as `YYYY-MM-DD` dates (days since epoch).
2. Scan `pump` (`p_site`, `p_id`, both via `visit`) to get the p_id values of site `$1`; if `$1` is outside
   `[p_site.min, p_site.max]` the set is empty and nothing is printed. Keep only ids inside `[r_pump.min, r_pump.max]`
   and map them to r_pump's stored domain (`v - r_pump.base`, monotone, so p_id order is kept).
3. Row range of `reading`: `[lower_bound_row($2), lower_bound_row($3))` on `r_day` (empty if `$2 >= $3`).
4. Parallel scan of that range in 65536-row zone-map blocks (dynamic scheduling, threads = min(T, ceil(rows/128K))).
   Blocks whose `r_pump` or `r_day` zone map cannot match are skipped. The hot loop is templated only on the
   `r_pump` width: a bitmap over `[min_sel, max_sel]` of the stored pump values decides membership. For the rare
   matching rows, `r_day`/`r_flow`/`r_pressure`/`r_power` are read with `Column::get`. The local pump index comes
   from a binary search in the sorted selection.
5. Per chunk, a per-day accumulator array over local pump indexes plus a touched list. It is flushed into
   (pump, day, cnt, sum_flow, max_pressure, sum_power) tuples whenever the day changes and at the end of the chunk.
   All tuples are sorted by (p_id, day), and partial groups from chunks that split a day are merged. This is correct
   even if rows are not ordered by day (more flushes).
6. Output: `avg_flow = (double)((long double)sum_cents / (cnt*100))`, printed with `std::to_chars` (shortest
   round-trip); peak pressure as an exact decimal; energy as int64. Sums stay in int64 in the stored domain, and
   `base*cnt` is added at the end. DECIMAL(10,2)/INTEGER bounds × 60 M rows fit easily.

## Store facts used and how they are checked
| fact | check | fast path | general path |
|---|---|---|---|
| `r_day_sorted` | `r_day.sorted && sort_key[0]=="r_day"` read from meta.txt | binary-search the row range | scan all rows with a per-row day filter (only on pump-matching rows) |
| `r_pump_span_small` | stored span of the selected pumps ≤ 2^28 | bitmap membership test | range test + `binary_search` per row |
Encodings/widths of every column are dispatched through `visit`/`get`, so any For width/base or Seq works.
`p_id` density is **not** assumed (the id values are collected directly). Zone maps are used only to skip blocks.
Both general paths were tested by compiling a variant with the facts forced false: EXACT on 3 parameter sets.

## Assumptions beyond the data document
None. PK uniqueness and FK validity are guaranteed by the contract. `$2`/`$3` are expected as valid 10-byte dates and
`$1` as an integer; malformed text gives exit code 2 (DuckDB would raise a cast error).

## Correctness (dev store `agent_s1`)
EXACT: default (63 rows); `1 2024-01-01 2025-12-31` (3874); `2000 1900-01-01 2100-12-31` (2217, also with 1 thread);
`777 2024-03-15 2024-03-16` (4); `1500 2025-12-31 2100-12-31` (3); empty results for site `0`, site `999999999999`,
and the reversed range `2025-07-01 > 2025-06-01`.

## Timings (warm, wall clock including fork/exec from bash, min of 7)
| params | 32 threads | 1 thread |
|---|---|---|
| default `1234 2025-06-01 2025-07-01` | 1.71 ms | 1.85 ms |
| full range `1 2024-01-01 2025-12-31` | 3.39 ms | 8.77 ms |
Not tuned further (stage `quick`). Obvious next steps: map only the needed column files instead of `Store::open`
mapping all ~40 files, a vectorised AVX-512 range pre-filter on `r_pump`, and a lighter thread start-up.

## Documentation gaps
- CATALOG does not say how `Store::open` behaves with many files (it mmaps every column file of every table, which
  is a fixed start-up cost for a 1-ms query). An option to map lazily, or a note about this, would help.
- The precise DuckDB `AVG(DECIMAL)` rounding (long double division of the hugeint sum by count·10^scale) is not
  documented. I used long double to match it; it would be useful to state how the checker compares DOUBLE output.
- Nested `visit` over 5 columns compiles ~4^5 instantiations and makes g++ take minutes. §4.1 says this is "fine for
  2–3 columns" but could warn more strongly.
