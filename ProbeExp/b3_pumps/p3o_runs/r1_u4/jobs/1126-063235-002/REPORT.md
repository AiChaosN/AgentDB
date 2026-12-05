# U4: per pump/day dashboard of one site (optimized)

## Plan
1. Parse the parameters. $1 is a BIGINT. $2 and $3 are validated YYYY-MM-DD dates; an invalid value exits 1, which matches DuckDB raising an error.
2. **Lean open.** The program parses `meta.txt` itself and mmaps only the 7 `.data` files it needs (p_id, p_site, r_pump, r_day, r_flow, r_pressure, r_power). `Store::open` took about 300 µs because it maps every file of every table.
   It reuses `agentdb::Column` (`visit`, `get`, `lower_bound_row`) from `store.h`.
3. **Row range.** The fast path binary-searches `r_day` for [lower_bound(d1), lower_bound(d2)).
   The thread count is then min(T, rows/96K, 16, chunks). More than 16 threads was measured to be slower, because page faults on the shared mappings contend.
4. **Thread pool.** Workers are spawned right away with pthreads (1 MB stacks), as a tree: each thread starts 2 children. They spin while the main thread selects the pumps.
5. **Pump selection.** An AVX-512 compare scans `p_site` in the stored domain. It is skipped when $1 is outside [min,max]. The site's p_id values are collected and sorted (the sort is skipped if they are already sorted).
6. **Scan.** Only `r_pump` is read for every row. The filter has two stages:
   - **Bloom pre-filter.** Two 1024-bit hash tables live in zmm registers and are probed with `vpermi2w` (or `vpermi2d` when r_pump is 4 bytes wide). That is 32 or 16 rows per step and needs no memory gathers.
   - **Exact check.** Each candidate is confirmed in a bitmap over [r_pump.min, r_pump.max].
   - **Fallbacks.** If the tables are too full (expected pass rate ≥ 8%), an AVX-512 gather tests the bitmap directly. Widths 1 and 8 use a scalar bitmap test. A key range of 2^31 or more uses a hash test.
   - **Matched rows.** Only for these are r_day, r_flow, r_pressure and r_power read. Values are aggregated per chunk: rows are in day order, so there is one accumulator slot per pump that is reset when the day changes.
7. **Merge.** Entries are bucketed by pump with a stable counting pass, which gives (pump, day) order. A day split across chunks shows up as adjacent entries, which are combined.
8. **Output.**
   - Pump ids and dates are pre-formatted; the date table is filled completely before formatting starts.
   - AVG = (double)sum_cents/(n*100.0), printed with `std::to_chars` (shortest round-trip). The checker accepts this as EXACT.
   - max(pressure) is printed as an exact decimal, sum(power) as an int64.
   - Large outputs are formatted in parallel, in pieces cut at pump boundaries, and written in order.
9. **General path** (`r_day` not sorted): a full scan with the same filter plus a day test, a per-chunk hash map on (pump, day), then a sort.

The program links statically and calls `_exit` after `fflush`. This removes about 0.1 ms of dynamic loading and teardown.

## Store facts used and how they are checked
- `r_day.sorted` is read from meta.txt and prints `PATH r_day_sorted=fast|general`. The general path was tested on a shuffled copy of the store and gave identical output.
- `enc`/`width`/`base`/`min`/`max` of every column are read per store, and the code dispatches on them:
  - SIMD paths exist for widths 2 and 4; widths 1 and 8 and `Seq` use the generic path.
  - r_pump min/max set the size of the bitmap, which is limited to a key range below 2^31; above that a hash is used.
- `dense` and the order of p_id are **not** assumed: p_id is read with `get()`, and the list is sorted if needed.
- From the data document: FKs are valid and there are no NULLs.
- Nothing about the data distribution is assumed for correctness. The Bloom filter's speed depends on the distribution, but its result is always confirmed exactly.

## Testing
- `check.py` gives EXACT at 1, 7 and 32 threads for 12 parameter sets (`tests.txt`). They include the default, the full range, ranges outside the data, an inverted range, a leap day, and sites that are nonexistent, 0 or negative.
- `mkvar.py` builds test copies of the store in which only the encoding or row order changes:
  - v1: u32 r_pump and p_site, r_day with a base of min, u64 r_flow, For p_id;
  - v2: shuffled readings, so r_day is unsorted (general path);
  - v3: u64 columns with a base of min;
  - v4: permuted pump table;
  - v5: one site owning all 50K pumps, which disables the Bloom filter and produces 5.5M output rows.

  All outputs are byte-identical to the dev store's, or for v5 identical across the code paths.
- Builds that force the gather path, the scalar path and the general path were also compared on the dev store.

## Timings (dev store, warm, whole process, min of 11; `/bin/true` takes about 0.22 ms here)
| params | before 1T | before 32T | now 1T | now 32T |
|---|---|---|---|---|
| default 1234 2025-06-01..07-01 | 1.24 ms | 1.18 ms | 0.26 ms | 0.25 ms |
| site 1, full 2 years | 9.1 ms | 4.2 ms | 2.1 ms | 0.65–0.76 ms |
| 321 2024-03-15..2025-02-11 | 4.5 ms | 2.3 ms | 0.94 ms | 0.49–0.55 ms |
| 1777 2025-09-01..12-01 | 2.0 ms | 1.6 ms | 0.43 ms | 0.31 ms |

What remains on large ranges is mostly minor page faults: about 1 per 64 KB of mapped column, around 1100 for the full range. The machine was shared during the measurements, so timings are noisy.

## Documentation gaps
- The catalog does not say how to handle invalid or empty date parameters. DuckDB raises an error, and this program exits with code 1.
- The catalog does not state DuckDB's exact AVG(DECIMAL) rounding. I used (double)sum/(count*100), which matches the oracle.
- The cost of `Store::open` (mapping every file) is not mentioned. For short queries it dominated the runtime.
