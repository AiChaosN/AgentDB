# U4 (dc50364b80db): query compiler report, stage `optimize`

The stage-`quick` version is kept in `dev/old/`. `dev/bench.cpp` is the timing harness (posix_spawn N runs, min/median).

## Plan (what changed and why)
1. **Static binary** (`-static`): the dynamic loader plus libstdc++ relocation cost ~0.4 ms of a ~1 ms query.
2. **Lean reader**: parse `meta.txt` directly and mmap only the 7 files needed (`p_site`, `p_id` if `For`, `r_pump`,
   `r_day`, `r_flow`, `r_pressure`, `r_power`) instead of `Store::open` mapping ~45 files. Skip all destructors with `_exit`.
3. **Pumps of the site**: AVX-512 equality scan of `p_site` (width 2/4; generic otherwise), then `p_id` per hit, sorted.
   The ids are mapped to r_pump's stored domain (`v - base`, monotone, so p_id order is kept).
4. **Row range**: `r_day` zone map → block, binary search inside the block, then a check of the result
   (`r_day[a-1] < v <= r_day[a]`). If that check fails, a plain binary search over the whole column is used.
5. **Membership test on r_pump**: a perfect hash of the selected stored values into 64 slots
   (`slot = (v*M mod 2^L) >> (L-6)`, M found by a seeded search). Lookup: `vpmullw` + `vpsrlw` + `vpermi2w` + `vpcmpeqw`
   per 32 rows (u16), or `vpmulld` + two `vpermt2d` + blend per 16 rows (u32). Large selections are split into up to 8
   hash groups. Microbenchmark over 6M rows: scalar bitmap 5.7 ms, AVX-512 gather bitmap 1.5 ms, perfect hash 0.17–0.3 ms.
   Any other case (width 1/8, `Seq`, or no hash found) uses a direct index table or binary search.
6. **Page mapping**: `madvise(MADV_POPULATE_READ)` per work unit on `r_pump`. For the 4 sparse columns it covers
   [first match, last match] of the unit. Populating costs ~0.9 µs per 64 KB; a fault-around trap costs 2.4–3.7 µs.
   It is only a hint, so a failure is ignored.
7. **Parallel scan**: units of 8K–64K rows, handed out dynamically. Consecutive work items go to different 2 MB regions of
   the files, because adjacent units share one page-table page and serialised on it. Thread count: one per ~256K rows,
   **at most 8**. On this machine, more threads populating the same files stopped scaling (full range: 8 threads
   0.49 ms, 16 threads 0.54 ms, 32 threads 0.75 ms).
8. **No mmap/brk while threads run**: thread stacks and per-thread bump windows (4 MB each, 2 MB aligned) come from one
   mmap before any thread starts. Malloc is set to 1 arena on a pre-grown heap. Before this, `pthread_create`'s stack
   mmap needed `mmap_lock` for writing and waited behind the workers' populate calls: 31 spawns took 2.8 ms.
   Threads are started as a binary tree and are never joined (main waits on a counter, then `_exit`).
9. **Aggregation**: per unit, a per-day accumulator over local pump indexes. It is flushed when the day changes, so the
   result is correct in any row order. Each unit's tuples are stably ordered by pump. Phase 2 runs in parallel over
   pump ranges: binary search per unit, stable counting sort, merge of days split across units (if a pump's days are
   not in order, which happens only on the general path, they are sorted first), then formatting into the thread's window.
   The main thread writes the buffers in order.
10. **AVG formatting**: DuckDB's value is `(double)((long double)sum / ((long double)(double)cnt * 100))`, printed as the
    shortest round-trip string. Fast exact case: `sum % cnt == 0`, `|sum/cnt| < 10^7` cents, and `(double)(sum/cnt)/100.0`
    equals that value. Then the shortest string is the decimal itself without trailing zeros: decimals of 15 digits or
    fewer round-trip uniquely, and below 10^5 the fixed form is never longer than the scientific one. Otherwise
    `std::to_chars`.

## Store facts used and how they are checked
| PATH line | check (read from the opened store) | fast | general |
|---|---|---|---|
| `r_day_sorted` | `sorted=1` of `r_day` in meta.txt | row range by zone map + binary search (result verified) | scan all rows, day filter per matching row |
| `r_pump_simd_phash` | `r_pump` is `enc=for` with width 2 or 4, and a perfect hash was found (≤ 8 groups) | AVX-512 kernel | direct table over [min,max] of the selection (≤ 2^22 entries) or binary search |

Pure encoding dispatch (Seq/For, width 1/2/4/8 for every column) is not logged as a PATH. Zone maps are used only as
documented (exact per-block min/max), and the row range they give is checked. The general paths were tested with
variants that force the fact false: EXACT on 5 parameter sets at 1 and 32 threads. The u32 kernel was tested on a
copy of the dev store with `r_pump` widened to 4 bytes, in `dev/` and deleted afterwards: EXACT on the same 5 sets.

## Assumptions beyond the data document
None about the data. `p_id` uniqueness is a contract (a `unique` is applied anyway). Malformed `$1`/`$2`/`$3` text
gives exit code 2.

## Correctness on the dev store (`agent_s1`)
EXACT at 1, 7 and 32 threads on 14 parameter sets: default (63 rows); `1 2024-01-01 2025-12-31` (3874, 2 hash groups);
`2000 1900-01-01 2100-12-31`; `777` one day; `1500 2025-12-31 2100-12-31`; `640 2024-06-15 2025-08-20` (1734);
`13 1900-01-01 2024-01-02`; `1999` across the year boundary. Also empty results: sites `0`, `-3`, `999999999999`,
the reversed range, and `$2 == $3`.

## Timings (warm, whole process incl. spawn, min of 40; stage-quick in brackets)
| params | 32 threads | 1 thread |
|---|---|---|
| default `1234 2025-06-01 2025-07-01` | **0.19 ms** (1.15) | **0.20 ms** (1.25) |
| full range `1 2024-01-01 2025-12-31` | **0.49 ms** (2.70) | **1.99 ms** (7.96) |
| 8 months `77 2024-03-01 2024-11-01` | **0.32 ms** (1.69) | **0.64 ms** (4.44) |
| empty (reversed range) | **0.10 ms** (0.80) | **0.11 ms** (0.81) |
At 1 thread, the full range is dominated by mapping ~60 MB of column pages (5 columns × 12 MB) and by formatting
3,874 rows. The process floor of a static binary here is ~0.07 ms.

## Documentation gaps
- CATALOG §7 recommends many threads with ~64K-row chunks. On this machine, concurrent first touch of the *same*
  column files stops scaling at ~8 threads, and adjacent chunks serialise on the shared 2 MB page-table page.
  `MADV_POPULATE_READ` (~4x cheaper than fault-around) and spreading threads over 2 MB regions are worth documenting.
- `Store::open` maps every file of every table, and the reader links libstdc++ iostreams. For sub-millisecond queries,
  start-up dominates: lazy mapping and a note about `-static` would help.
- The exact DuckDB `AVG(DECIMAL)` rounding (long double) and the expected DOUBLE text form (shortest round-trip,
  `to_chars` style) are not documented. How `check.py` compares DOUBLEs is not stated either.
- Zone maps are described as exact, but there is no file-size or format check. I validate the binary-search result
  instead of trusting the zone map alone.
