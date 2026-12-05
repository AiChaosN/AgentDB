<!-- Written by the E2 q09 agent; the harness did not let the sub-agent create this file, so the coordinator saved it verbatim from the agent's final message. -->

# q09 (TPC-H Q9, product type profit) — REPORT

**Verdict on the development store (SF1):** `EXACT` (175 rows) at 1, 2, 3, 5, 7, 13, 16, 31, 32, 33 and 64 threads. Every fallback path was also forced in test builds (generic scan, no year ranges, no `ps_offsets`, 128-bit sums, non-`Str` p_name, all generic at once, no AVX-512); all gave `EXACT`.

### Plan
1. **Phase A (part filter).**
   - Search p_name for `green` with AVX-512 over each 4096-part chunk's text: compare `g` at i and `n` at i+4, then check `ree`.
   - Map each hit back to its row by walking the offsets; reject hits that cross a row boundary.
   - Each green part sets the bits of its partsupp rows `[ps_offsets[p], ps_offsets[p+1])` in a bitset over partsupp rows (atomic OR).
2. **Phase B (lineitem scan).** Streams only `l_partsupp_row`, `l_extendedprice`, `l_discount` and `l_quantity`.
   - Stage 1, per 2048 rows: AVX-512 gather from the bitset, then compress the matching row indices into a selection vector.
   - Stage 2, on selected rows: amount = `ep*(100-disc) - ps_supplycost[r]*qty`, exact in units of 1/10000.
   - Nation group = `sgroup[ps_suppkey_row[r]]`.
   - Year needs no per-row work. Orders are sorted by date and lineitem is clustered in orders' row order, so each year is one lineitem row range: `li_offsets[lower_bound(o_orderdate, Jan 1)]`.
   - The partsupp row gives both the part (filter) and the supplier (`l_suppkey = ps_suppkey`), so `l_partkey`, `l_suppkey` and `l_orderkey` are never read.
3. **Grouping.** GROUP BY the n_name string (nation rows with equal names merge), ordered bytewise, then year descending. Sums are printed as exact DECIMAL(38,4).

### Process-level optimisations
At about 1 ms per run, start-up matters.
- **Static link (`-static`):** exec plus dynamic loading drops from 0.48 to 0.11 ms.
- **Lazy store (extended copy of store.h):**
  - `Store(dir, false, true)` parses catalog.txt with a string_view parser and maps nothing.
  - `need(table, col)` maps only the 14 files used.
  - Store open went from 0.66 ms to about 0.06 ms.
  - The new parser was verified field-by-field (73 columns, facts, props, zone maps) against the original.
- **Threads:**
  - Started as a binomial tree on preallocated stacks: the last thread starts after about 0.15 ms instead of 0.38 ms.
  - Main starts the tree before parsing. Setup is published in stages, and waiting threads pre-touch the pages of their own scan range.
- **Barriers and completion:**
  - Phase B starts when all phase-A chunks are done, not when all threads have arrived.
  - Main waits on a completed-morsel counter, writes the result and calls `_exit` without joining.
  - This removed the cost of late-scheduled threads: 2.4 → 1.2 ms at 32 threads.
- **Morsel ranges:** 16384-row morsels in T contiguous home ranges with stealing. No heap allocation inside workers.
- **Thread cap:** `min(num_threads, online CPUs / 2)` = 16 on this machine. The scan is memory-bandwidth-bound; SMT siblings add contention, not bandwidth.
- **Software prefetch:** 4 KB ahead in the scanned columns. The warm 1-thread kernel went from 4.2–4.7 to 3.8 ms.

### Store facts relied on, and how each is checked (at run time, per store)
| fact | used for | check / fallback |
|---|---|---|
| `pk_unique` (part, supplier, partsupp, orders, nation) | each FK join hits at most one row | fact; else `ASSUMPTION VIOLATED`, exit 3 |
| row-id columns are int32 | raw int32 access | `width==4`/`enc`; else exit 3 |
| `part.ps_offsets=1` | green part → its partsupp row range | fact, plus width, `n`, `off[0]==0`, `off[P.rows]==PS.rows`; else pass over `ps_partkey_row` |
| `o_orderdate.sorted`, `orders.li_offsets=1`, `lineitem.clustered_by_order=1` | year = contiguous lineitem row range | facts, plus end checks on offsets and ranges; else per-row year via `l_orderkey_row` |
| `fk_valid.{ps_suppkey, ps_partkey, l_partkey,l_suppkey, l_orderkey, s_nationkey}` | no -1 row ids in the fast kernel | facts, plus supplier-nation range check; else generic kernel skipping -1 |
| widths ep=4, disc=1, qty=2, supplycost=4 | typed fast kernel | `enc`/`width`; else generic `decode()` path |
| column min/max | int64 vs 128-bit sums | int64 only if `R < 2^62 / rows`; else unsigned 128-bit sums, exact whenever the total fits |
| p_name is `Str` | SIMD text search | `enc`; else per-row `str(i).find` |

Nothing is derived from the development data.

### Timings (SF1, warm, whole process, min of 20 runs; load avg ~7)
| version | 32 threads | 1 thread |
|---|---|---|
| first correct | 3.89 ms | 10.1 ms |
| + lazy store, AVX-512 | 3.2 ms | 7.3 ms |
| + completion barrier, home ranges, pre-touch | 2.7 ms | 6.8 ms |
| + tree spawn | 2.39 ms | 6.8 ms |
| + no join / `_exit`, `-static` | 1.16 ms | 6.15 ms |
| + fast parse, staged setup, thread cap, prefetch (**final**) | **0.95 ms** (median 1.0–1.25) | **5.77 ms** (median 6.4) |

### What did not help
- **`MADV_HUGEPAGE` on 2 MB-aligned file mappings:** faults stayed at one per 64 KB (no huge-page mapping).
- **Scalar branchless filter instead of the AVX-512 gather:** same speed; the filter is limited by memory streaming.
- **Staged setup:** neutral under load at 32 threads; kept because it pre-touches pages during setup.
- **More than 16 threads:** worse on the shared machine.
- **Remaining cost:** phase B is close to memory bandwidth for about 66 MB per scale factor, plus about 1400 minor faults of about 1 µs each.

### CATALOG.md: missing, unclear or wrong
- **Store open cost:** about 0.66 ms (parse plus about 150 mmaps) is more than half of a 1 ms query. store.h should offer selective or lazy mapping and a faster parse than `fgetc`.
- **`li_offsets` vs `clustered_by_order`:** the relationship is unclear (is the offsets column valid or present when a fact is 0?).
- **Row-id width:** "always 4" has no fact to check against.
- **n_name uniqueness:** not stated, so GROUP BY n_name must group by the string; per-column uniqueness of string columns could be recorded.
- **Example file:** `examples/q6.cpp` is referenced but unavailable.
- **Page faults:** the catalog could say that faults (one per 64 KB) dominate small queries and that huge-page mapping of store files does not apply.
