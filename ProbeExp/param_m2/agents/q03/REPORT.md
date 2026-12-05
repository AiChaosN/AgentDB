# q03 (parameterized Q3) — report

Verdict on the development store (SF1): **EXACT** for all 277 parameter sets tried (default, 225 extreme date pairs
from 0001-01-01 to 9999-12-31, absent / empty / near-miss segments, random dates), at 1 and 32 threads.

## Plan
`./q03 <store> <threads> <segment> <order_date_bound> <ship_date_bound>`

1. Read `catalog.txt` with a reader of my own (same grammar as store.h) that keeps only the 12 columns and the
   facts of the 3 tables this query uses, and maps only the files actually needed (at most 10).
2. `$1` -> dictionary code of `c_mktsegment` (linear scan of the dictionary; absent -> empty result).
3. Orders row range by binary search on the sorted `o_orderdate`:
   `hiRow` = first row with date >= $2; with the spread fact `lo <= l_shipdate - o_orderdate <= hi`:
   `loRow` = first row with date >= $3-hi+1 (earlier orders cannot have a lineitem shipped after $3),
   `midRow` = first row with date >= $3-lo+1 (from here on *every* lineitem ships after $3: `l_shipdate` is
   neither tested nor mapped). If `$3-hi+1 >= $2` the answer is empty without touching any data file.
4. Scan orders rows `[loRow, hiRow)` in 4096-row morsels: (A) AVX-512 gather of the segment byte of
   `o_custkey_row` -> compressed list of qualifying rows; (B) per qualifying order one masked 8-lane step over its
   `li_offsets` range: `sum(ep * (100 - disc))` as exact 64-bit integers (units of 1/10000), ship-date test only
   below `midRow`. One orders row = one group, so there is no hash table. Per-thread top-10 by (revenue, row); date
   and key are only read for candidates (ties are resolved on the real `o_orderdate`, `o_orderkey` values).
5. Threads: `T = min(threads, 0.4 * rows^(1/4))` (7 at the default parameters, 14 for the whole table), started
   as a binary tree; each owns a contiguous partition of the morsels and then steals from the others. The main
   thread waits for *morsels* to finish, not for threads, so a thread that starts late costs nothing. Exit with
   `_exit` right after `write`.
6. General path (any required fact missing): single-threaded hash join on the key columns, handles duplicate
   keys; uses no loader-created structure.

## Store facts relied on, and how each is checked
All read from the catalog of the store that is opened; if one is missing the general path runs.

| fact | used for | check |
|---|---|---|
| `o_orderdate` `sorted=1` | date range = row range | catalog, else general path |
| orders `li_offsets=1`, lineitem `clustered_by_order=1`, `fk_valid.l_orderkey=1`; `li_offsets` width 4, n = orders+1, `sorted=1`, min >= 0, max <= lineitem rows | lineitems of an order = `[off[r], off[r+1])` | catalog; plus at run time `off[0]==0 && off[orders]==lineitem rows`, else `ASSUMPTION VIOLATED`, exit 3 |
| orders `fk_valid.o_custkey=1`, `fk_rowid.o_custkey=o_custkey_row`, width 4, min >= 0, max < customer rows | customer of an order | catalog |
| orders `pk=o_orderkey pk_unique=1`, customer `pk=c_custkey pk_unique=1` | one orders row = one group, one join partner | catalog |
| lineitem `spread.l_shipdate-o_orderdate=lo,hi` | `loRow`, `midRow`, early empty answer | optional: without it the scan starts at row 0 and tests `l_shipdate` everywhere |
| `min`/`max` of `l_shipdate`, `o_orderdate` | empty / "all qualify" shortcuts; keeps `$3` inside int16 before it is broadcast | optional |
| widths: `l_shipdate` 2, `l_extendedprice` 4, `l_discount` 1, and `max|ep| * max|100-disc| * lineitem rows <= INT64_MAX` from recorded min/max | typed AVX-512 kernel with 64-bit sums | else a kernel using `get()` and `__int128` |
| file size = n * width | mapping | `fstat` on every mapped file, else exit 2 |
| `c_mktsegment` codes are 1 byte and the file leaves >= 3 readable bytes in its last page | 4-byte gather over a byte column | file size mod 4096; otherwise (or for any other string encoding) a padded byte array is built |

Not relied on: dictionary order, row order for tie-breaks, TPC-H value domains (<= 7 lineitems per order,
positive revenue, `o_shippriority` = 0, the 5 segment names), any row count or key range.

Paths the development store never takes (general hash join, `__int128` kernel, no spread fact, padded segment
array, build without AVX-512) were exercised only through compile-time test switches on the SF1 store: all EXACT
on 262 parameter sets x 3 thread counts. They were **not** run on a store that really lacks the facts, and nothing
was run on a 3x/10x store (none available to me). The thread rule was tuned on SF1 only.

Also run: an ASan/UBSan build on 5 parameter sets (clean), and 11,200 repeated runs at 2/7/32/64 threads on 4
parameter sets (all exit 0 with output identical to the 1-thread run).

## Timings (whole process, warm cache, min / median of 400 runs, microseconds)
Measured with a posix_spawn+waitpid loop; an empty static binary measures 65-75 in the same loop. The machine was
shared (load average 2-18), so medians moved by 10-20% between sessions.

| parameters | orders rows scanned (estimated from the date range) | 1 thread | 32 threads |
|---|---|---|---|
| `NOPE 1995-03-15 1995-03-15` (segment absent) | 0 | 87 / 107 | 87 / 103 |
| `BUILDING 1993-03-15 1995-03-15` (empty by spread) | 0 | 78 / 89 | 79 / 100 |
| `BUILDING 1994-12-01 1995-03-15` | ~10 K | 163 / 224 | 164 / 178 |
| `BUILDING 1995-03-15 1995-03-15` (default) | ~75 K | 286 / 328 | 219 / 262 |
| `AUTOMOBILE 1994-01-01 1993-06-01` | ~210 K | 470 / 543 | 242 / 294 |
| `HOUSEHOLD 1996-06-01 1994-01-01` | ~625 K | 1004 / 1202 | 321 / 417 |
| `MACHINERY 1998-12-31 1992-01-01` (everything) | 1.5 M | 2121 / 2423 | 412 / 495 |

Where the time goes (default, 1 thread, ~285): process start + exit of a static binary ~65, catalog 8, segment 7,
date search 8, mapping 7 files 18, scan ~125, output 6, unmapping at exit ~35-45 (stage minima of a `-DTIMING`
build; the last item is the remainder). For the whole table at 1 thread about 40% is the kernel handling ~10 K
pages: ~320 us to unmap them (measured with an explicit `munmap`, ~30 ns/page) and an estimated ~600 us to fault
them in (16 pages per fault; estimated from `MADV_POPULATE_READ` of the same ranges taking 530-650 us while the
total run time stayed the same).

## What helped
- Own catalog reader + mapping only what is needed: opening the store with `adb::Store` and exiting takes 605 us
  by itself (static build) — more than twice the whole default query.
- Static linking: an empty dynamically linked C++ binary takes ~405 us here, a static one ~65.
- Early empty answer from the spread fact (no data file touched): 78 us.
- Threading, all changes together: whole table at 32 threads 795 -> 412 us. First version: threads created one
  by one from main, one shared morsel counter, join (795). Tree start + waiting for morsels instead of joining:
  ~670-720. Per-thread partitions with stealing: ~430. Thread-count rule below: ~412.
- Thread count growing with rows^(1/4) instead of rows/40000: default 280 (1 thread) -> 219 (7 threads); the
  whole table was best at 11-16 threads, 32 threads were 15-20% slower.

## What did not help
- `MADV_POPULATE_READ` (store.h `prefault`) before the scan: same total as plain faults (2404 vs 2350 us).
- `MADV_HUGEPAGE` on the mappings: accepted, but no PMD mappings (`FilePmdMapped` 0, same fault count).
- Software prefetch of the next orders' lineitems, distance 0/6/12/16: within noise. Left in at 12.
- Morsel size 2048 / 4096 / 8192: within noise.
- Unmapping from the workers to parallelise the exit cost was not built: an explicit `munmap` of the scanned
  columns cost 638 us in the 32-thread run against 322 us single-threaded (presumably TLB shootdowns; not
  investigated).

## CATALOG.md: missing, unclear or wrong
1. "Construction takes < 1 ms" is true but hides that it is the dominant cost for a query like this (605 us vs
   ~150 us of real work). store.h has no way to open only some columns or to map lazily.
2. Section 5 gives the Q3 range as `o_orderdate in [X-121, X)`, which only holds when both dates are equal. With
   independent parameters it is `($3-hi, $2)`. The *lower* spread bound is not mentioned as useful at all: orders
   with `o_orderdate > $3-lo` need no `l_shipdate` test, which removes that column from most of a large scan.
3. "With a warm page cache [page faults are] cheap" is misleading: faulting in costs roughly 55 ns per 4 KB page
   and unmapping at exit ~30 ns more; for the whole-table case that is about 40% of the single-thread time.
   `prefault` does not reduce it.
4. The grammar in section 7 shows a fixed key order on `col` lines; the real file has e.g.
   `sql=CHAR decl=1 enc=char1` for `o_orderstatus`. Keys must be parsed as an unordered set.
5. It is not stated that `fk_valid.<fk>=1` implies every rowid is inside `[0, rows of the referenced table)`;
   I additionally check the rowid column's recorded min/max.
6. No fact for the maximum number of lineitems per order. It would give a tight overflow bound and allow a
   fixed-width kernel; I bound sums by the total lineitem row count instead.
7. `examples/q6.cpp` is referenced but not published.

## Files
`q03.cpp`, `build.sh`, `timeline.log`; development tools: `test.py` (oracle comparison over many parameter sets),
`bench.cpp` (process timing loop), `stages.py` (per-stage minima of a `-DTIMING` build).
