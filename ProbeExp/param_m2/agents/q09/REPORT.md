<!-- Written by the P2 (Fable 5.2) param q09 agent; the harness did not let the sub-agent create this file, so the coordinator saved it verbatim from the agent's final message. -->

## Plan

```
phase 1 (parallel, 4096 part rows per chunk)
    substring search over the contiguous p_name text of the chunk (AVX-512: first byte + last byte compare,
    memcmp of the middle, hit position -> row through the offsets, hits straddling two rows rejected)
    -> bitmap over part rows (25 KB at SF1, 250 KB at SF10)
    + verify "every part has exactly 2^s partsupp rows, stored in part order": ps_offsets[p] == p << s
    no part matches -> print nothing, exit (lineitem is never touched)
phase 2 (parallel, 16384 lineitem rows per task, tasks never cross a year boundary)
    filter : l_partsupp_row (4 B/row, the only column read for every row); part row = psrow >> s;
             AVX-512 gather on the bitmap + compress -> selection vector (2048 rows per batch)
    payload: only for selected rows: ps_supplycost[psrow], ps_suppkey_row[psrow] -> supplier -> nation (1-byte
             array), l_extendedprice, l_discount, l_quantity; software prefetch 24 selected rows ahead
    sum    : int64 units of 1/10000 into per-thread [year segment][nation row] accumulators, plus a row count
             (a group exists iff count > 0, not iff sum != 0)
finish  merge threads, map nation row -> n_name, merge nations with the same name (GROUP BY is on the name),
        sort by name (bytes) and year DESC, print DECIMAL(38,4)
```

The year of a lineitem costs nothing per row. Orders are sorted by `o_orderdate` and lineitem is stored in orders' order, so each year is one contiguous lineitem range. The boundaries come from the `o_orderdate` zone map, a binary search inside one block, and `li_offsets`.

Process-level work, which is most of the 32-thread time at SF1:
- **Static binary** (`-static`): about 0.4 ms less per process. `build.sh` falls back to a dynamic binary if `libc.a` is missing.
- **Own catalog reader:** about 25 us, against about 160 us for `adb::Store`, which parses every line into maps and maps about 150 files. Only the 17 files of the 15 columns used are mapped. `store.h` is used unmodified for `adb::Column` and the date helpers.
- **Thread handling:** detached workers on one pre-mapped stack area, with no malloc in workers. The create loop went from 0.8 ms to about 0.45 ms for 31 threads. Threads are created only while work is left and are never joined; the main thread waits on a counter of threads holding unmerged results, prints, and calls `_exit`.

## Store facts relied on, and how each is checked

| fact / property | used for | check at run time | if it does not hold |
|---|---|---|---|
| `lineitem fk_valid.{l_partkey,l_suppkey / l_partkey / l_suppkey / l_orderkey}=1`, `partsupp fk_valid.{ps_partkey, ps_suppkey}=1`, `supplier fk_valid.s_nationkey=1` | every lineitem has exactly one partner in every join; rowids used without a -1 test | facts read from catalog.txt; recorded min/max of each rowid column must lie in `[0, rows of referenced table)` | general path: every rowid tested for -1 (row dropped) and for range (`ASSUMPTION VIOLATED`, exit 3) |
| `orders li_offsets=1`, `lineitem clustered_by_order=1`, `o_orderdate sorted=1` | year is constant per contiguous lineitem range | facts read; `li_offsets[0]==0`, `li_offsets[rows]==lineitem rows`; every boundary search must advance and offsets must be ordered, else exit 3 | general path: `o_orderdate[l_orderkey_row[i]]` per row |
| zone map of `o_orderdate` is the exact per-block min/max | narrows the boundary search to one block (fewer page faults) | used only if the column has a zone map and is sorted | plain binary search |
| `part ps_offsets=1` and uniform fan-out (observed, not in the catalog) | part row = `l_partsupp_row >> s`: one 4-byte column both filters and addresses partsupp, with a part-sized bitmap | `partsupp rows == part rows << s`, then every `ps_offsets[p] == p << s` is compared, in parallel inside phase 1 | filter on `l_partkey_row` instead (still the fast path) |
| widths: `l_extendedprice` 4, `l_discount` 1, `l_quantity` 2, `ps_supplycost` 4; rowid/aux columns `int` width 4 | typed pointers in the kernel | `enc`/`width` read per column | other value widths: same kernel with `Column::get()`; other rowid widths: general path |
| exact `min`/`max` of the four value columns, lineitem row count | proves each product and the whole sum fit in int64 | bound computed in 128 bits, must be below 2^62 | general path with `__int128` |
| `p_name` encoding | search method | `enc` and offset width read | `Str` with 4/8-byte offsets: SIMD search; `Dict`: `dict_match` plus codes; anything else: `str(i).find` per row |
| nation has at most 256 rows | 1-byte supplier-to-nation array, small accumulators | row count read | general path (hash aggregation) |
| DECIMAL in hundredths, DATE in days since 1970, string bytes as in the input | arithmetic, `year_of`, `contains` as a byte search | format properties ("always") | — |

The general path (row at a time, `Column::get`, one hash map per thread) needs no fact at all.

**Testing of the fallbacks.** They were exercised on the development store through compile-time switches: `-DFORCE_GENERAL`, `-DFORCE_GEN`, `-DFORCE_NOU`, `-DFORCE_GENERIC_MATCH`, `-DSCALAR_FILTER`, `-DFORCE_LROUTE`, and `-march=x86-64-v3` for the non-AVX-512 code. That is 8 builds x 4 thread counts x 40 parameters = 1280 runs, all byte-identical to the oracle-checked output (`./test.sh`). A further 2000 runs of the delivered binary at 8 and 32 threads showed no failure.

**Sanitizers.** ASan/UBSan builds of the three main paths report nothing. They had to be retried: with g++ 11.4 on this kernel, libasan itself dies at random with a `DEADLYSIGNAL` loop, which `exp/asan_detached.cpp` (a trivial detached-thread program) reproduces in 20–35 % of runs.

**Not exercised**, because only the SF1 store may be used: 8-byte string offsets, a `Dict` or `FixStr` `p_name` on real data, a store where a recorded fact is false, and larger scale factors.

## Timings (development store, whole process from spawn to exit, warm cache)

Measured with `./bench` (posix_spawn + waitpid), minimum of 2 x 40 runs. The machine was shared (load 2–10); medians are 10–30 % higher.

| parameter | matching lineitems | 32 threads | 1 thread |
|---|---|---|---|
| `green` (default) | 5.3 % | 1.01 ms | 4.92 ms |
| `lavender` | 5.5 % | 1.02 ms | 5.44 ms |
| `an` | 33 % | 1.18 ms | 8.79 ms |
| `e` | 98 % | 1.56 ms | 14.7 ms |
| `zzzz` (no part matches) | 0 | 0.34 ms | 0.44 ms |

For scale, an empty static program costs 0.08 ms in the same harness. The first correct version (store.h `Store`, dynamic binary, joined `std::thread`s) measured:

| parameter | 32 threads | 1 thread |
|---|---|---|
| `green` | 1.88 ms | 5.78 ms |
| `e` | 2.56 ms | 21.8 ms |
| `zzzz` | 1.26 ms | 0.99 ms |

Where the time goes at SF1, 32 threads, `green`:
- about 0.13 ms exec and exit;
- about 0.10 ms catalog, mapping and year boundaries;
- about 0.45 ms creating 31 threads, which work meanwhile;
- the scan ends about 0.3 ms later.

In a thread-count sweep of an earlier build, more than about 12 threads no longer helped at SF1. My estimate is that the scan pulls 55–70 MB through memory, and the thread ramp is as long as the work.

At 1 thread the filter is gather-bound (about 1.6 ms for 6 M rows in a stand-alone test). The rest is memory traffic and page faults: measured about 1.1 us per 64 KB fault-around, so an estimated 1.3 ms for the roughly 80 MB touched.

## What did not help

- **Tree-shaped thread creation** (threads creating threads): about 0.5 ms until all 31 run, against 0.2–0.3 ms serially.
- **`MAP_POPULATE` / `MADV_POPULATE_READ`:** 0.33 ms against 0.39 ms of faults per 24 MB, and a serial populate hurts 32 threads.
- **Branch-free dense loop** ("visit every row, filtered rows to a trash slot"): 3x slower at medium selectivity (`an` 29 ms against 9 ms at 1 thread, because it fetches partsupp lines of non-matching parts) and no gain at 98 %. Source kept in `var/q09_densetrash_rejected.cpp`.
- **Supplier from `l_suppkey_row`** (sequential) instead of `ps_suppkey_row[psrow]`: `green` 8–9 ms against 5.2 ms at 1 thread, neutral for dense parameters. It is used only when the partsupp rows that can be hit exceed 16 MB, for example SF10 with a dense parameter; that choice is untested at that scale.
- **Prefetch tuning:** distances of 8, 16 and 48 instead of 24, and a stream prefetch on the filter column, were all within noise.
- **Stripping the dense loop:** removing the random lookups, or the aggregation, leaves 1-thread `e` at about 10–12 ms. The dense case is bound by streaming 66–90 MB, not by the kernel's instructions.

## CATALOG.md: missing, unclear or wrong

- **No uniform-fan-out fact.** `part.ps_offsets` exists, but nothing records that every part has the same number of partsupp rows (4 on TPC-H). With such a fact, `l_partsupp_row >> 2` is the part row and one column serves as both filter and lookup key. I had to prove it by scanning `ps_offsets` on every run; a fact such as `part ps_fanout=4` would remove that scan.
- **No access path from part to lineitem.** A selective part predicate still reads 4 bytes of every lineitem row. The catalog does not say so, and section 5 only covers date-selective scans. This is the floor for this template.
- **No year or month boundaries.** Grouping by `extract(year FROM o_orderdate)` needs the first orders row and first lineitem row of each year. They have to be found by zone map, binary search and `li_offsets` (20–40 us of page faults). A handful of recorded boundaries would make it free.
- **Store-open cost is understated for short queries.** "Construction takes < 1 ms" is true (I measured about 0.16 ms), but that is about 15 % of this query at SF1. `store.h` has no lazy or per-column open, so I wrote a separate catalog reader.
- **Ranges of rowid columns.** Section 3.1 says unresolved rows hold -1, but not that resolved values are guaranteed to be below the row count of the referenced table. I use the recorded min/max as the check.
- **Fact keys.** Keys contain commas and dashes (`fk_valid.l_partkey,l_suppkey`, `spread.l_shipdate-o_orderdate`) and values contain commas. Section 7 should say "split at the first `=`".
- **Page-fault advice.** Section 5's suggestions (`prefault`, `populate=true`) did not pay off here. The `examples/q6.cpp` reference is not available to query agents.
- **Nothing found to be wrong.** Encodings, widths, facts and statistics of the SF1 store all matched the document.

## Files

- `q09.cpp`: the program.
- `store.h`: unmodified copy of the published header.
- `build.sh`: builds `./q09`.
- `test.sh`: oracle check plus all fallback builds.
- `bench.cpp`: process timer.
- `exp/`: small measurement programs (thread creation, page-fault against populate, raw scan speed, the libasan reproduction).
- `var/`: the first correct version and the rejected dense loop, for reference.
