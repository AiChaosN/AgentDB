# U5 query compiler report (stage: optimize)

## Plan
The query plan is the same as in the quick stage:
1. `$2` → days → row range `[lower_bound_row($2), rows)` on the sorted `r_day`.
2. `contains(r_note,$1)` is evaluated once per dictionary entry. No entry matches → empty result, no scan. All entries match (or `$1` is empty) → no per-row test.
3. `split_part(p_fw,'.',1)` is evaluated once per `p_fw` dictionary entry, giving group ids in bytewise order. These feed a `group[pump slot]` table.
4. Parallel chunk scan, then a parallel merge of the per-thread "pump seen" arrays. count(DISTINCT r_pump) per group = the number of seen pumps of that group, because each pump has exactly one `p_fw`.

What changed for speed. The baseline was the quick-stage program. Gains are from separate in-process timers, measured under heavy machine load.
- **Static binary** (`-static`): about −0.5 ms of dynamic loading per run.
- **Own `meta.txt` parser** that maps only the 9–10 files of the 6 columns used, instead of every file of every table. No iostreams.
- **Group build without sort**: one pass over the `p_fw` dictionary bytes. Majors are usually non-decreasing in dictionary order; that is checked, and they are sorted only if not (e.g. `"1!x" < "1.y"`). Cost dropped from ~200 µs to ~30 µs. The `group[pump slot]` table is filled **while the worker threads start**.
- **Scan kernel**:
  - Group accumulators are split into 16 lanes (`row & 15`, when ≤ 64 groups). This removes store-to-load forwarding chains.
  - Count and stored pressure are packed into one `uint64` per lane: count in the high 32 bits, sum in the low 32. This is only done when pressure is stored in ≤ 16 bits; the lanes are flushed after each chunk (32K rows · 65535 < 2³², enforced by a `static_assert`).
  - All by-reference captures are copied into locals. Otherwise the byte stores into `seen[]` alias them and force reloads, which made the kernel 2× slower.
  - Single-thread scan of all 6M rows: 11 ms → ~4 ms.
- **AVX-512 VBMI note filter** for 1-byte codes: a 256-entry byte LUT via `vpermi2b`, and the selection vector built with register `vpcompressd`. A scalar fallback is used otherwise.
- **Threads**:
  - Thread count = min(T, rows / 256K).
  - Tree spawn: thread t starts 2t+1 and 2t+2, on stacks preallocated in one mapping.
  - Only threads that start while chunks remain take part. The first thread to run out closes the set, so the barrier never waits for a late thread.
  - Threads are **never joined**: they park, and `main` prints and calls `_exit`. Joining cost ~370 µs at 23 threads, from per-thread stack release and TLB shootdowns.
  - All per-thread state lives in one anonymous mapping; each thread faults in its own part.

## Store facts used (read from `meta.txt` at run time; one `PATH` line each on stderr)
| fact | fast path | general path |
|---|---|---|
| `r_day_sorted` (`r_day.sorted`) | binary-search the row range | scan all rows, skip chunks whose zone-map `zmax < $2`, test each row |
| `r_note_dict` (`enc==dict`) | match per dictionary entry, filter codes (VBMI for 1-byte codes) | `string_view::find` on each Plain slice |
| `p_id_dense` (`dense`) | pump row = key − base | direct array over `[r_pump.min, r_pump.max]` (if range ≤ 2²⁶ or ≤ 4·pumps), else sorted keys + binary search |
| `p_fw_dict` (`enc==dict`) | majors per dictionary entry | per-row hash map |

Runtime guards:
- `r_pump.min/max` must lie within `p_id.min/max`. Otherwise `ASSUMPTION VIOLATED` and exit 3.
- In the non-dense paths, an `r_pump` key with no pump row goes to a guard group (or a flag in search mode). That also triggers `ASSUMPTION VIOLATED` and exit 3, never a wrong answer.
- If per-thread seen arrays would exceed 512 MB, the program uses one shared array with relaxed atomic stores.
- All encodings and widths are dispatched with `visit`/`visit_codes`/`visit_offsets`.

## Assumptions beyond the data document
None.

## Verification
- **Fast paths:** the final binary gives `EXACT` for 15 parameter sets: default, empty text, `'' 1900-01-01`, `' ' 2100-12-31`, `über`, `ü 1970-01-01`, `valve 3`, `manuel`, `zzz`, `ok 2023-05-05`, `r 2024-01-02`, and others. Each set was run at 1, 5 and 32 threads. The same sets were also run on a build without VBMI.
- **General paths:** the dev store takes every fast path, so these were exercised by test builds with `-DFORCE=<bits>`. These force unsorted day, non-dense pump with a direct array, binary-search pump slots, the shared seen array, the general `p_fw` path, no lanes / no packing, and all of these combined. Every one gave `EXACT` at 1 and 32 threads.
- **Not exercised:** the Plain `r_note` path. It is unchanged from the quick stage.

## Timings (dev store, warm, whole process, min of 15 runs)
The machine was shared and heavily loaded (load average 25–34 on 32 threads). An idle machine should do better at 32 threads.

| params | quick stage, 1 thr | **now, 1 thr** | quick stage, 32 thr | **now, 32 thr** |
|---|---|---|---|---|
| `sensor 2025-01-01` (default) | 2.57 | **1.41** | 2.60 | **0.51** |
| `'' 1900-01-01` (all 6M rows) | 11.46 | **4.54** | 2.72 | **0.89** |
| `o 2024-06-01` (~80% of 4.5M) | 9.20 | **4.51** | 2.68 | **0.90** |
| `zzz 2024-01-01` (no match) | 1.18 | **0.15** | 1.30 | **0.17** |
| `e 2025-12-01` | 1.51 | **0.43** | 1.71 | **0.50** |
| `valve 2024-09-15` | 2.92 | **1.71** | 2.44 | **0.60** |

All times are in ms. Spawning `/bin/true` costs ~0.2 ms in the same harness. At 1 thread the rest is mostly first-touch page faults and DRAM reads of ~15 MB. Pre-populating with `MADV_POPULATE_READ` did not help. Under load, the spread at 32 threads comes from preempted threads holding a chunk; the thread-count heuristic is a compromise for that.

## Documentation gaps
- It does not say how AVG of a DECIMAL must be computed to match exactly. I used `double(sum_cents) / (count · 100.0)`, printed shortest round-trip.
- The bytewise ordering of `fw_major` under DuckDB's default collation is not stated. Bytewise was assumed, and it matched.
- There is no store variant (shuffled / Plain / non-dense) to test the general paths against. I forced them at compile time instead.
- `Store::open` maps every file of every table, plus `.cnt` and `.zmap` files the query may not need. That is ~70 syscall groups per run. A lazy-mapping open, e.g. `Store::open(dir, {columns})`, would help every query compiler. I wrote a minimal one here.
- §7 calls fault cost minor. On this machine, joining threads and first-touch faults dominate sub-millisecond queries, which is worth saying.
