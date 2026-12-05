<!-- Written by the P1 param q09 agent; the harness did not let the sub-agent create this file, so the coordinator saved it verbatim from the agent's final message. -->

# q09 — TPC-H Q9 template (`contains(p_name, $1)`), AgentDB store

## Plan
1. **Store open (restricted)**: `store_q09.h` is `store.h` plus a constructor that takes a list of `table/column` names.
   It parses the whole catalog but mmaps only the 14 columns used, and reads the catalog with `fread` instead of `fgetc`.
   This cut setup from about 0.55 ms to about 0.25 ms.
2. **Phase A** (parallel, work-stealing over 2048-part chunks and 16K-supplier chunks):
   - Search for `$1` in `p_name`. For `Str` columns, one chunk's text is searched as one contiguous range with an
     AVX-512 first/last-byte filter plus `memcmp`, with `memmem` for the tail. A hit is mapped to its row through the
     offsets (a short linear scan, then a binary search), and it counts only if it lies entirely inside that row.
     `Dict` and `FixStr` encodings use a generic `str()`/`dict_match` path.
   - Fused path: each matching part's partsupp rows `[ps_offsets[p], ps_offsets[p+1])` are set in a bitset over
     partsupp rows. The bits are collected per chunk; interior words are written with plain stores and the two
     boundary words with an atomic OR.
   - Supplier row → nation-name group table. Groups are the distinct `n_name` values in byte order, so equal names
     merge. An unresolved nation goes to a "trash" group that is never printed.
3. **Phase B** (generic path only): scan `ps_partkey_row` against a part bitset to build the partsupp bitset.
4. **Phase C** (parallel over 16384-row lineitem blocks):
   - Select rows branch-free by testing `l_partsupp_row` against the partsupp bitset (100 KB at SF1, stays in L2).
   - For each selected row, add `ep*(100-disc) - ps_supplycost[psrow]*qty` into `[group][year]`. This is exact
     int64 in units of 1e-4, and the int128 path is used when the value bounds could overflow.
   - The order year is constant for a block when `o_orderdate` is sorted and `year(od[zone_min(l_orderkey_row)]) ==
     year(od[zone_max])`. Otherwise it is looked up per row, through a date→year table.
   - **Dense needles** (more than 15% of partsupp rows qualify): take the supplier from `l_suppkey_row`, a sequential
     read, and prefetch `ps_supplycost` during the selection pass.
   - **Sparse needles**: take the supplier from `ps_suppkey_row[psrow]`, and prefetch both lookups 16 matches ahead.
5. Merge the per-thread arrays into int128 totals. Print groups with count > 0, ordered by name, then by year
   descending. Then `fflush` + `_exit(0)`, which skips munmap and the TLB-shootdown cost (about 1 ms at 32 threads).
6. Threads are started as a binary tree, where thread t starts 2t+1 and 2t+2. The binary is linked with `-static`,
   which saves about 0.35 ms of dynamic loading.

## Store facts relied on, and how they are checked
| fact | use | check / fallback |
|---|---|---|
| `pk_unique` on part, partsupp, supplier, nation, orders | a rowid join yields at most one partner | if any is not true, print `ASSUMPTION VIOLATED` and exit 3 |
| rowid / aux columns are int32 (width 4) | raw `int32_t*` access | width checked, otherwise exit 3 |
| `part.ps_offsets=1` (+ aux column, n = rows+1) | fused part→partsupp expansion | otherwise the generic phase B scans `ps_partkey_row` |
| `fk_valid.ps_suppkey` | skip the -1 test while building the bitset | otherwise each row is tested for -1 |
| `fk_valid.l_partkey,l_suppkey` | no bounds test on `l_partsupp_row` | otherwise the generic (CHECK) kernel tests the bounds |
| `fk_valid.l_suppkey` | dense mode reads the supplier from `l_suppkey_row` | otherwise the supplier comes from `ps_suppkey_row` |
| `s_nationkey_row` -1 or out of range | — | mapped to the trash group (always checked) |
| `l_orderkey_row` -1 | — | zone min must be ≥ 0 for the block-year path; the per-row path skips -1 |
| `o_orderdate.sorted` + `l_orderkey_row` zone map + `block_rows == 16384` | year constant per block | otherwise the year is computed per row |
| `o_orderdate` min/max | year range, date→year table | table only if the range ≤ 2^20 days, else `year_of` |
| column min/max of ep, disc, qty, supplycost | int64 accumulators cannot overflow (bound × rows < 9e18) | otherwise int128 accumulators |
| enc/width (ep int32, disc int8, qty int16, supplycost int32, o_orderdate int16) | typed fast kernel | otherwise the generic `get()` kernel |

Nothing is derived from the development data. Testing switches (environment variables, off by default):
`Q09_FORCE_GENERIC`, `Q09_NO_YCONST`, `Q09_FORCE_I128`, `Q09_LSUP_FRAC`, `Q09_TIMING`.

## Validation
`check.py` gave EXACT for every combination below, all with exit code 0:
- Stores: sf1, sf1_shuf, sf3 and sf10.
- Parameters: green, e, zzz, Green, a, navajo, a 20-letter non-match, plus about 15 more on sf1.
- Thread counts: 1, 3, 5, 7 and 32.
- Kernels: the fast kernel everywhere, and the generic kernel combined with the per-row year path on sf1, sf1_shuf
  and sf3; the int128 path and both dense/sparse modes on sf3.

## Timings (wall time of the whole process, warm cache, min of 10–20 runs; the machine was shared, load 8–13)
| store | threads | green (default) | e (dense, about 98% of partsupp rows) | zzz (empty) |
|---|---|---|---|---|
| SF1 | 32 | 1.70 ms (later rerun under heavier load: 2.2) | 2.39 ms | 1.23 ms |
| SF1 | 1 | 6.9 ms | 19.4 ms | 3.8 ms |
| SF10 | 32 | 16.1 ms | 28.5 ms | — |
| SF10 | 1 | 112 ms | 259 ms | — |

At SF10 the peak RSS is about 1 GB, almost all of it mapped store pages.

At 32 threads on SF1, the time breaks down roughly as:
- about 0.4 ms process start + store open;
- about 0.3 ms thread start + phase A;
- about 1 ms phase C, which is bandwidth-bound: about 55–66 MB of lineitem columns touched.

## What helped / what did not
- Helped:
  - `_exit` after printing: −1 ms at 32 threads.
  - `-static`: −0.35 ms.
  - Restricted mmap: −0.3 ms.
  - SIMD substring search: phase A at 1 thread went from 1.65 to 0.75 ms.
  - Per-chunk local bitset instead of one atomic per partsupp row: phase A for a dense needle went from 4.2 to 2.2 ms
    at 1 thread.
  - Dense mode (`l_suppkey_row` + prefetch in the selection pass): SF10 `e` at 1 thread went from 456 to 259 ms.
- Did not help:
  - Starting the threads before setup to overlap catalog parsing: about 0.2 ms **slower**, apparently because the
    thread-stack mmaps contend with the store mmaps. Reverted.
  - Large fixed prefetch distances: these hurt sparse needles, which is why there are two modes.
  - Using `ps_suppkey_row` for dense needles, or `l_suppkey_row` for sparse ones: slower in each case.

## CATALOG.md gaps / unclear points
- It does not say that `munmap` and the `~Store` teardown cost about 1 ms at 32 threads (TLB shootdowns). Query
  programs should `_exit`.
- It does not say that `store.h` maps all ~150 files eagerly (0.3–0.5 ms) and gives no way to map a subset.
- The semantics of `l_partsupp_row` could be stated more strongly. The partsupp row it names has
  ps_partkey = l_partkey **and** ps_suppkey = l_suppkey, so the supplier of the partsupp row is the lineitem's
  supplier. This is implied but never stated.
- It is unclear whether the zone map of a rowid column (`l_orderkey_row`) can contain -1 when `fk_valid=0`. The
  program assumes it can.
- It does not say whether `n_name` (or other `Str` columns) can repeat. GROUP BY on a name must merge rows with the
  same name; this program handles it.
- §5 says "`o_orderdate` ranges are exact", but the date→year mapping per block (min/max order row from the
  `l_orderkey_row` zone) is a useful idiom that is not mentioned.
