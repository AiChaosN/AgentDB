# U2 query compiler report (stage: optimize)

## Plan (fast path)
Keys are addressed as `idx = key - r_pump.min` over the r_pump key range (keys outside it have no reading → no group).
1. **Phase 1 (parallel items):** pump chunks (4096 rows; AVX-512: model-prefix table gather + installed compare,
   matches compressed to a buffer) write `candrow[idx] = row+1`; service chunks (16384 rows; AVX-512 kind/cost
   compare, compress, branch-free) set `servk[idx] = 1`. The last item to finish builds the bitmap
   `bm = candrow!=0 && servk` (AVX-512, 64 keys per step) and Q = number of possible groups.
   Q = 0 → empty result, no reading scan.
2. **Phase 2 (parallel items of 32768 rows, blocks pruned by the r_pressure zone map):** per 16 rows one u32 compare
   `pressure >= $3` (stored domain) and a compress of `r_pump - off` into a buffer (no branch per row). When the buffer
   is full: compact mode (Q ≤ range/4): drop rows whose bitmap bit is clear (branch-free), then `cnt[slot]++`, slot =
   bitmap rank (rank per 64-key word + popcount, so no key-sized slot array); keyed mode (Q large): `cnt[idx]++` for
   every passing row, non-groups are filtered at merge.
3. **Phase 3:** sum the per-thread counters (serial when small, else parallel items of 512 entries with local top-20),
   final top-20 by (count desc, p_id asc); groups with count 0 are not emitted (inner join). p_model of the 20 winners
   from `candrow` → pump row.

Process-level: static link (`-static`, saves ~0.35 ms of dynamic loading); light store open (parses meta.txt and maps
only the 12 files used, sizes taken from meta, no fstat); one anonymous arena allocated before any thread starts holds
all work arrays and the thread stacks (no mmap in the parallel phases); threads are detached, thread 1 spawns the rest
so the main thread starts working immediately; phases are separated by item-completion counters, not thread
barriers; waits spin 256 pauses then `sched_yield` (essential on an oversubscribed machine); exit via `_exit`.
Early exits (no scan): `$3 >= r_pressure.max`, `$5 >= v_cost.max`, `$2 <= p_installed.min`, `$4` not in the v_kind
dictionary, no model matching the prefix, any table empty.

**General path** (`r_pump` key range ≥ 2^26 or ≥ 2^32 pump rows): hash table key → slot, std::thread parallel scan.
Scalar fallbacks inside the fast path for column widths 8 / `Seq` and for `Plain` strings.

## Store facts relied on (all read from meta.txt of the opened store)
| fact | use | PATH line |
|---|---|---|
| `p_model.enc == Dict` | prefix evaluated once per dictionary entry | `p_model_dict` (general: per-row `str(i)`) |
| `v_kind.enc == Dict` | equality on code; code −1 ⇒ empty | `v_kind_dict` (general: per-row string compare) |
| `r_pump.max - r_pump.min < 2^26` | direct key-index arrays | `r_pump_key_range_direct` (general: hash) |
| r_pump, r_pressure `enc == For`, width ≤ 4 | 16-lane u32 SIMD scan | `reading_widths_simd` (general: scalar loop) |
| v_pump, v_cost `For` width ≤ 4, v_kind Dict, `v_pump - r_pump.min` within ±2^31 | 16-lane SIMD service scan | `service_widths_simd` (general: scalar) |
| column min/max, base, width; r_pressure zone maps; file sizes = rows×width etc. (catalog §2/§4) | stored-domain predicates, early exits, block pruning, map sizes | always present |

Not relied on: p_id density/Seq, any row order, FK coverage. From DATA_PUMPS.md only: PK `p_id` unique (one row per
key), FKs valid, no NULLs. Nothing else assumed about the data.

## Verification
check.py EXACT for 16 parameter sets × threads {1, 4, 32} (48/48), incl. default, `'' 2100-12-31 -1.00 INSPECT -1.00`,
`'' 2023-06-30 150.00 REPAIR 0.00`, `H 2019-07-15 237.45 CALIBRATE 1500.50`, `HX-3 … 420.005 …` and all empty-result
edges (`NO-`, `NOSUCHKIND`, `1900-01-01`, pressure/cost `1000000.00`). The general code paths were exercised on the
dev store through a test-only `-DFORCE=` build (scalar instead of SIMD, string instead of dict, hash path, forced
keyed / compact counters): all EXACT for 6 parameter sets × {1, 3, 32} threads.

## Timings (dev store, warm, whole process incl. fork/exec, min / median of 31 runs; machine load avg ≈ 30–38)
| params | 32 thr new | 32 thr before | 1 thr new | 1 thr before |
|---|---|---|---|---|
| default `HX- 2016-01-01 420.00 REPAIR 2000.00` | **0.57** / 0.71 ms | 1.81 / 2.0 | **1.31** / 1.44 | 7.1 / 8.2 |
| `'' 2100-12-31 -1.00 INSPECT -1.00` (everything) | 1.29 / 1.65 | 2.50 / 3.1 | 2.83 / 3.15 | 5.4 / 6.5 |
| `H 2019-07-15 237.45 CALIBRATE 1500.50` | 0.72 / 0.85 | 2.04 / 2.5 | 2.75 / 2.89 | 10.5 / 11.6 |
| `AQ- 2023-06-30 150.00 FLUSH 0.00` | 0.88 / 1.18 | 1.88 / 2.1 | 3.12 / 3.24 | 8.1 / 8.7 |

Tried and rejected: `MADV_POPULATE_READ` per item (slower than fault-around: 1.4 vs 0.9 ms scan at 1 thread);
AVX-512 bitmap gather per 16 rows plus a per-row bit loop (branch mispredictions; 2.5 ms vs 0.9 ms); pure spin-waits
(median 2.9 ms at 32 threads on the loaded machine, vs 0.8 ms with yield).
A trivial static binary already takes ~0.1 ms and creating 31 threads ~0.15 ms, so at 32 threads most of the remaining
time is process/thread start-up and page faults on the 24 MB of r_pump + r_pressure.

## Documentation gaps
- The catalog does not state that file sizes are exactly `rows×width` (`.data`), `nblocks×16` (`.zmap`),
  `(dict_size+1)×4` (`.dictoff`), `dictoff[dict_size]` (`.dictstr`); this program relies on that (§2 implies it).
- `Store::open` maps every file of every table (~40 mmaps); for short queries that is a measurable share of the run.
  A lazy or per-column open in store.h would help every query.
- §7 says `MAP_POPULATE` is "usually not better"; on this machine `MADV_POPULATE_READ` was also worse than lazy faults.
- Not stated: `zmap`/`data` are `nullptr` for 0-row tables (this program exits early then); how parameter literals
  with more than 2 decimals are cast (rounded half away from zero here; not distinguishable with the oracle).
