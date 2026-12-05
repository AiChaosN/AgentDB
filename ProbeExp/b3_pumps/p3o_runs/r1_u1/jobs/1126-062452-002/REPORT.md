# U1 query compiler report (stage: optimize)

## Plan
1. `mini_open.h` parses `meta.txt` without iostreams and mmaps **only** the 9 files this query needs:
   r_day, r_pump, r_state(+cnt), r_flow, r_power, p_site, s_region(dict/off/cnt). It skips zone maps and the other tables.
   The program ends with `_exit` after flushing, so nothing is unmapped or destroyed.
2. Empty result early-out: `$1` not exactly one byte, `r_state.cnt[$1]==0`, or `[$2,$3)` disjoint from `[r_day.min,r_day.max]`.
3. Region rank per site (dict codes; or sorted distinct strings if Plain). Then a `uint16` table indexed by the
   stored `r_pump` value gives the region; pump values with no parent get an extra slot `nreg`.
4. Row range `[rb,re)` comes from two binary searches on `r_day` (sorted). It is cut into fixed chunks. Each worker reads the
   day of its chunk's first and last row and binary-searches month boundaries only inside its own chunk. The month is then
   constant per segment, so `r_day` is never read per row.
5. Kernel (AVX-512, used when power/flow stored values are ≤2 bytes, pump ≤4 bytes and nreg ≤256):
   for 16 rows at a time it compares state bytes into a mask (all-zero → skip), gathers the region from the uint16 table, packs
   `1 | power<<11 | flow<<37` into 64 bits and compresses the matching rows (in registers; compress-to-memory is slow on Zen).
   A scalar pass then does a single `PK[region] += packed` per matching row. Per-region results are flushed every 1024 rows,
   which keeps every packed field exact (count < 2^11, sums < 2^26).
   Fallbacks: a scalar packed kernel (masked or branchy by selectivity), an unpacked scalar kernel, and the general path.
   The general path is the previous version: per-row day filter, per-row month lookup, optional hash maps.
6. Threads: a pthread tree with 256 KB stacks starts 31 threads in ~0.1 ms instead of ~0.4 ms. Thread count is
   min(T, ceil(rows/262144)), because first-touch page faults contend and extra threads cost more than they help.
7. Output in (region rank, year, month) order. Energy is an exact int128 integer (r_power is INTEGER); avg_flow is
   `(double)sum_cents/(cnt*100.0)` printed `%.17g`.

## Store facts used (checked at run time, one PATH line each)
- `s_region_dict` (`s_region.enc==Dict`): codes are ranks; otherwise sort distinct strings.
- `s_id_dense`, `p_id_dense`: array-index joins; otherwise hash maps.
- `r_day_sorted`: row-range binary search + per-chunk month split; otherwise full scan with per-row day filter.
- `dense_groups`: groups×threads ≤ 2^24 → dense arrays; otherwise per-thread hash maps.
- `r_pump_array`: the r_pump stored span ≤ 2^26 and nreg < 65535 → uint16 lookup table; otherwise the general path.
- `narrow_values`: r_power and r_flow are `For` with width ≤ 2 → packed kernels; otherwise the unpacked scalar kernel.
- `r_state` must be Char1 (exit 3 otherwise). A matching row whose pump has no parent → exit 3 (impossible under the FK contract).

## Assumptions beyond the data document
None. The AVX-512 path is compiled only if `__AVX512BW__` is defined (it is with -march=native on the target).

## Testing
`tests.sh` runs 15 parameter sets (empty-string/multi-byte/lowercase state, reversed, out-of-range, single-day,
leap-day, month edges) at 1 and 32 threads: all EXACT. I also forced every fallback with test-only macros
(`NOAVX` with both kernel choices, `FORCE_NOFAST`, `FORCE_NODENSE`, `FORCE_PLAIN`, `FORCE_UNSORTED`, `FORCE_NOPACK`):
all EXACT. A randomized unit test compared the AVX kernel with a scalar reference for pump widths 1/2/4 and value
widths 1/2, with unaligned starts and tails: 0 mismatches.

## Timings (dev store, warm, whole process, min of 10 runs; machine shared, noisy)
| params | 1 thread | 32 threads | (previous version 1 / 32) |
|---|---|---|---|
| R 2025-03-01 2025-09-01 (default) | 1.45 ms | 0.63 ms | 6.1 / 2.0 ms |
| I full 2 years | 3.65 ms | 1.03 ms | 10.1 / 2.9 ms |
| F 17 days | 0.39 ms | 0.36 ms | 1.15 / 1.17 ms |
| M full | 3.35 ms | 0.97 ms | 5.0 / 2.55 ms |
At 32 threads, about half of the remaining time is first-touch page faults on the mmapped columns (≈0.4 ms for 42 MB).

## Documentation gaps
- `Store::open` maps every file of every table (~40 mmaps) and parses meta with iostreams. That costs ~0.1 ms, which matters
  for sub-millisecond queries. A lazy or column-selective open in `store.h` would help everyone.
- A Char1 column's `.cnt` has 256 entries indexed by byte (§4.5; easy to miss).
- How AVG over a DECIMAL should be converted to double to match DuckDB is not stated; sum/(count*100) gives EXACT.
