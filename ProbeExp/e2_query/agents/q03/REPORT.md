<!-- Written by the E2 q03 agent; the harness did not let the sub-agent create this file, so the coordinator saved it verbatim from the agent's final message. -->

## Plan
1. **Open only what is needed.** A local copy of `store.h` adds a constructor that loads only the 9 column files the query reads: `c_mktsegment`, `o_orderdate`, `o_custkey_row`, `o_orderkey`, `o_shippriority`, `li_offsets`, `l_shipdate`, `l_extendedprice`, `l_discount`. Catalog lines for other columns are skipped, the catalog is read in one go, and zone maps and exceptions are not loaded.
2. **Segment filter.** `'BUILDING'` is turned into a dictionary code with `dict_find`. If the code is -1 the result is empty. If the column is not a dictionary, a per-customer byte mask is built from `str()`.
3. **Order range.** The query needs `o_orderdate < 1995-03-15`. Using the spread fact's upper bound `hi`, it also needs `o_orderdate >= X+1-hi`. Both bounds come from a binary search on the sorted `o_orderdate`. On SF1 this is 75K of 1.5M orders.
4. **Kernel**, run in chunks of 2048 orders.
   - **Phase A (AVX-512):** gathers the segment code of each order's customer, compares it, and writes the matching order rows to a list. There are no branches, and an unresolved rowid (-1) never matches.
   - **Phase B:** walks each selected order's contiguous lineitem range. Up to 8 lineitems take one masked SIMD step that applies `l_shipdate > X` and sums `ep*(100-disc)` as 64-bit integers; longer ranges use a scalar loop. Software prefetch runs a few orders ahead.
   - **Top 10:** each thread keeps its own top 10 (revenue descending, then o_orderdate, then o_orderkey to break ties). A group exists only if at least one lineitem qualifies. Revenue is exact integer arithmetic in units of 1/10000.
5. **Threads.**
   - One worker per 32768 orders in the date range, never more than requested: 2 on SF1, 6 on SF3, about 22 on SF10.
   - The first helper thread is started at the top of `main`, so its creation overlaps opening the store. Helpers then start further helpers in a binary tree.
   - Helpers are detached pthreads with 256 KB stacks and no heap allocation.
   - Chunks are claimed dynamically. `main` waits on a counter of finished chunks, never joins threads, and exits with `_Exit`.

## Store facts relied on, and how each is checked
| Fact | Check | If it does not hold |
|---|---|---|
| orders and customer `pk_unique` | `fact_true` | `ASSUMPTION VIOLATED`, exit 3 |
| `orders.li_offsets=1` | fact, plus width 4, n = rows+1, `off[0]=0`, `off[n]=lineitem.rows` | Fact false: single-threaded lineitem scan through `l_orderkey_row`. Inconsistent array: exit 3 |
| `o_orderdate.sorted` | column stat | Full orders scan, date predicate re-tested |
| `spread.l_shipdate-o_orderdate` | `has_fact` | No lower date bound |
| Encodings and widths | `enc`/`width` | Generic kernel through `get()` with `__int128` sums |
| 64-bit sums cannot overflow | `max\|ep\|·max\|100-disc\|·rows < 2^62` | `__int128` path |
| 4-byte gather past the end of the segment codes is safe | page-offset test | Padded copy |

Test-only macros (`T_NOCSR`, `T_UNSORTED`, `T_NOSPREAD`, `T_GENERIC`, `T_NOAVX`) force each fallback path; all combinations tried are EXACT on sf1 and sf3.

## Timings (minimum over many runs)
| Version | SF1, 1 thread | SF1, 32 threads | SF3, 1 thread | SF3, 32 threads |
|---|---|---|---|---|
| v1: published `store.h`, dynamic linking, scalar kernel | 1.50 ms | 1.62 ms | | |
| + static linking | 1.08 | 1.19 | | |
| + open only the needed columns | 0.69 | 0.83 | | |
| final: AVX-512 kernel, thread count sized to the work, early-started detached helpers | **0.30** | **0.265** | **0.625** | **0.364** |

Inside the process on SF1, opening the store now takes about 0.08 ms instead of 0.5 ms. The kernel takes 0.12–0.2 ms the first time and 0.06 ms if run again, so the first pass is limited by memory latency and page faults.

## What did not help
- **More threads:** on SF3, 27 workers took 0.59 ms, 13 took 0.43 ms and 6 took 0.38 ms. Starting a thread costs 20–50 µs here, and each chunk gets about twice as slow when many threads run at once.
- **Serial `std::thread` start and join:** 0.36 ms for 31 threads, so I replaced it with the tree.
- **Pre-populating the page tables (`MADV_POPULATE_READ`):** costs as much as the page faults it avoids.
- **2 MB-aligned mapping with `MADV_HUGEPAGE`:** no change.
- **Software prefetch:** only about 5% at 1 thread on SF3. I kept it because it does no harm.

## CATALOG.md: missing, unclear or wrong
- **Opening the store is expensive for small queries.** "< 1 ms" is true, but about 0.45 ms of it (around 150 mmaps, plus a character-by-character catalog parse that builds a map for every column) dominates a sub-millisecond query. An API that opens only named columns would help.
- **The §5 thread advice hurts small queries.** "Hand out blocks to ≤32 threads" ignores thread start cost and the per-thread malloc arena; the docs should say to size the thread count to the work.
- **`li_offsets=0`.** It is not said whether the offsets array is still present and correct for orders that do have lineitems.
- **Padding of value files.** It is not stated whether `.v` files are padded, which decides whether SIMD gathers may read past the end.
- **Silent defaults in `store.h`.** An unknown `enc=` value becomes `FixStr` and an unknown `sql=` value becomes `Offsets` without any error.
- **Which widths grow with scale.** §8 lists SF1 widths only. It should say which are fixed by the TPC-H value ranges (dates, discount, extended price) and which grow with scale (keys).
- **Missing example.** `examples/q6.cpp` is referenced but not available to query agents.
