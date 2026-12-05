# U3 query compiler report (stage optimize)

The previous program (stage quick, kept in `baseline_quick/`) was correct; this stage makes it faster.
**Verdict on the dev store: EXACT** on 18 parameter sets (default, edges, random), at 1 and 32 threads.

## Where the time went (measured, dev store, warm)
- Whole-process minimum for an empty program: 0.49 ms with dynamic libstdc++, 0.10 ms when statically linked.
- `agentdb::Store::open` took 0.35 ms. It parses with iostreams and opens and mmaps all ~45 files of the store.
- The scan has to touch ~30 MB: `r_state` 6 MB, `r_power` 12 MB, and `r_pump` 12 MB. The 24K anomalies fall on every
  `r_pump` page. Mapping these page-cache pages costs ~0.13 µs/page, so ~1 ms of CPU. MAP_POPULATE,
  MADV_POPULATE_READ, pread into reused buffers and 2 MB-aligned mappings were measured: none was better than plain
  touch faults.
- Creating a thread costs 6–20 µs. Beyond ~10 threads, an extra thread costs more than it saves for this data volume.

## Plan (what changed against the quick stage)
1. **Static binary** (`-static`).
2. **Lean store opener** (`lean_store.h`). It is a reduced copy of `store.h` with the same `Column` semantics
   (`visit`, `visit_codes`, `str`, `find_code`, …). It parses `meta.txt` with POSIX `read`, without iostreams, and
   mmaps only the files this query uses: `s_soil`, `s_name`, `p_site`, `r_state` (+`.cnt`), `r_power`
   (+`.zmap`), `r_pump`, `v_day` (+`.zmap`), `v_pump`, `v_cost`, plus `s_id`/`p_id` data only on general paths.
3. Site filter: test `s_soil` against the two parameter bytes, giving a compact slot per selected site.
4. **One parallel pass** over work items, handed out by an atomic counter:
   - Pump chunks: pump row → site slot, through the `p_site` values and the `s_id` key map.
   - Reading chunks: AVX-512 64-row masks for `r_state = 'R'` AND `r_power = 0`, for every stored width. A hit's
     slot is found through `r_pump` and the pump map. Hits found before the pump map is complete are buffered
     (64K rows per thread; when the buffer is full the thread waits for the map).
   - Service chunks: selection on `v_day >= $1`, then pump → slot, then count and sum of `v_cost` (stored domain;
     `base*count` is added at the end).
5. Threads: `min(num_threads, data bytes / 3 MB, work items)`. That is 10 on the dev store and 32 on a 10× store.
   Spawning also stops early once the remaining work is small. Stacks and all per-thread memory come from one
   anonymous mapping, so no malloc arena is created per thread. Each worker adds its counters into the global ones
   under a spinlock when it finishes, so the merges overlap with other threads' work.
6. Top 25 by insertion into a fixed array. Output and the `PATH` lines are each written with a single `write`, then
   the program calls `_exit(0)`.
7. Exactness: costs are summed in `unsigned __int128` (no overflow for any row count or width). Joins that find no
   key (out-of-range or absent) drop the row, as SQL does, so no foreign-key assumption is needed.

## Store facts relied on (all read at run time)
| fact | `PATH` line | fast path | general path |
|---|---|---|---|
| `s_soil.enc == Char1` | `s_soil_char1` | byte lookup table | `str(i)` compared with both parameters |
| `s_id.dense` | `s_id_dense` | site row = key − base (bounds-checked) | hash map key → slot |
| `p_id.dense` | `p_id_dense` | pump map built in parallel, indexed by pump row | serial build: array over [min,max] if < 2^26, else hash map |
| `r_state.enc ∈ {Char1, Dict}` | `r_state_codes` | compare codes (`'R'` byte / `find_code("R")`, u8 or u16) | per-row `str(i) == "R"` |

Exact facts used only to skip work (no `PATH` line, no assumption involved): `r_state.counts['R']`,
`r_power.min/max` (is 0 possible?), `v_day.min/max` (all rows, or none), and the `r_power`/`v_day` zone maps per
block. Encodings and widths are always dispatched with `visit`/`visit_codes`, and the AVX-512 kernel covers power
widths 1/2/4/8 and state codes u8/u16. `block_rows` is read from meta and not assumed to be 65536.

The general paths were exercised on the dev store with a test-only compile switch (`-DFORCE_GENERAL=1|2`). That
covers the hash site map, the direct-array and hash pump maps, the string state test and the string soil test.
All were EXACT and byte-identical to the fast path. A build with an 8-entry hit buffer was also EXACT, which
exercises the wait-for-pump-map path.

## Assumptions beyond the data document
None. Primary-key uniqueness comes from the data document.

## Timings (dev store, warm, whole process, min of 21–41 runs; shared machine, noisy)
| parameters | 32 threads new / old | 1 thread new / old |
|---|---|---|
| 2025-01-01 C P (default) | **0.48 ms** / 2.41 ms | **1.49 ms** / 2.64 ms |
| 1900-01-01 L S | 0.58 / 2.45 | 1.70 / 3.34 |
| 2024-06-30 S S | 0.54 / 2.26 | 1.51 / 2.53 |

The 32-thread breakdown, roughly: process start 0.1 ms, meta + site filter + mappings 0.1 ms, spawning ~10 threads
0.1–0.2 ms (overlapping with the scan), scan to completion ~0.25 ms, output < 0.05 ms. The 1-thread time is near the
measured floor of ~1.1 ms for faulting in the 30 MB.

`tools/bench.c` is the fork/exec timing harness. The other files in `tools/` are the microbenchmarks behind the
choices above.

## Documentation gaps
- `Store::open` maps every file of every table eagerly. That costs ~0.35 ms per process, more than the whole query
  needs for its 30 MB scan. A lazy or selective open in `store.h` (or a note in §7) would help every query.
- §7 suggests "~64K-row chunks" and more threads. For a short query, thread creation (6–20 µs per thread) and
  process start-up (0.4 ms of dynamic linking) dominate; the catalog says nothing about either.
- As in the quick stage: the catalog does not say whether a `CHAR(1)` column is always `Char1`, so a general path
  is kept. It also does not say that `block_rows` is fixed at 65536; the code does not depend on it.
