# h5: busiest (UserID, minute, SearchPhrase) groups, top 10

The query is `GROUP BY UserID, minute(EventTime), SearchPhrase ORDER BY count DESC, keys LIMIT 10`.
On the dev store it has 1.07 M groups for 1.1 M rows (97 % of the groups have count 1).

## Plan
* **Key = codes.** `key = ucode << (6+sbits) | minute << sbits | spcode`. Here `sbits` and `ubits` are
  the bit widths of `ncodes-1`, read per store. The minute is `((base mod 3600 + code) mod 3600) / 60`.
  It uses 32-bit arithmetic when `code + base mod 3600 < 2^32`; otherwise it uses 64 bits. A dict-encoded
  EventTime goes through a per-code lookup table. The code-to-value map is strictly increasing, so an
  ascending key gives the ORDER BY tie-break `UserID, m, SearchPhrase`. Only the 10 output rows are decoded.
* **num_threads = 1: sketch plus exact check (`SketchEngine`).**
  * Pass 1 fills a saturating u8 count sketch of about one bucket per row (2 MB on dev): `sk[b] >= min(255, count(g))`.
  * L1 is the largest value that at least 64 buckets reach (a SIMD count-≥ binary search).
  * Pass 2 aggregates exactly only the rows whose bucket value is ≥ L1. If the 10th best count it finds
    is ≥ L1, the result is exact: every group with count ≥ L1 is in the table with all of its rows.
  * Otherwise pass 3 adds the rows whose bucket value lies in [c10, L1), where c10 is that 10th best count.
  * If c10 < 2, or that range would hold more than N/8 rows, the program runs the full engine below.
  * On dev: L1 = 7, about 1 K candidate rows, 2 passes.
* **num_threads > 1: radix-partitioned exact aggregation (`Fast`).**
  * The key is scrambled bijectively: `h = key*A mod 2^kb`. The partition is the top `pbits` of `h`.
    Only the residual of `rbits = kb - pbits` bits is stored, in W bytes. `pbits` is chosen to minimise
    fresh memory; on dev that gives kb = 43, 2048 partitions and W = 4.
  * Phase 1 hands out 16 K-row morsels through an atomic counter. Each morsel makes a histogram pass, then
    recomputes the keys and scatters the residuals into its own exact-size slice of one arena, with u16
    offsets per partition. This leaves no chunk waste and no shared pages.
  * Phase 2 hands out groups of 16 adjacent partitions. Each partition is aggregated in a packed table
    (`slot = count << rbits | residual`, load ≤ 1/3, Fibonacci slot hash) in the thread's scratch memory
    from phase 1, which is already faulted in. An exact running top-10 is kept on every increment, so the
    table is never scanned. The true key is recovered as `h*A^-1 mod 2^kb` only when a count reaches the
    current 10th best. The per-thread top-10 lists are merged at the end.
  * Threads are started by running threads (each new thread starts two more, plus one before each
    morsel), with stacks taken from one up-front mapping. The process does not join its threads: it uses
    `_exit`. It is linked statically, which saves about 0.35 ms of dynamic loading per run.
* **Fallbacks.** If the key needs more than 63 bits (for example UserID stored as `for` with width 8 and
  a huge range), a generic chunk-list engine runs with 128-bit keys. If it needs more than 127 bits, the
  program prints `ASSUMPTION VIOLATED` and exits 3.

## Store facts used and how they are checked
* `enc`, `width`, `ncodes`, `base`, `int_dict` and `str_dict` of UserID, EventTime and SearchPhrase are
  read from the opened store. Every width (0/1/2/4/8) and every encoding (`for`/`dict`) is handled.
* **Codes lie in [0, ncodes)** for all three columns. This is needed so that the packed fields do not
  overlap. It is checked at run time from the zone maps (`zone_max < ncodes` for every zone); if it fails,
  the program exits 3.
* The code-to-value map is strictly increasing, and string order is byte-wise. This is a property of the
  format, not a per-store fact, and it is used only for ORDER BY tie-breaks. Sortedness, histograms,
  `eventdate_is_date_of_eventtime` and the row order are **not** used.
* Column types are checked (VARCHAR/non-VARCHAR); a mismatch exits 3.

## Correctness checks
* `EXACT` on the dev store for T = 1, 2, 3, 4, 8, 31, 32, 33 and 100.
* Every engine was forced through test switches and gave `EXACT` at T = 1 and 32: Fast with T = 1, the
  generic engine, the u128 engine, and the dict-EventTime lookup path (compile-time switch `TEST_TDICT`).
* Sketch passes 2/3 and the fallback were exercised by forcing L1 = 2, 3, 9, 12, 30 and 255
  (`TEST_L1`): all `EXACT`.

## Timings
Dev store, whole process, minimum over 31 runs on a loaded shared machine (load average 6-8):

| version | 32 threads | 1 thread |
|---|---|---|
| v1: 2-pass histogram/scatter, global array, `std::thread`, dynamic link | 3.3 ms | 15.8 ms |
| v3: chunk lists + tables mapped up front + packed slots | 1.67 ms (static link) | 12.5 ms |
| final: Fast (W = 4 residuals, morsel layout) / sketch for 1 thread | **0.97 ms** | **3.04 ms** |

Medians are about 1.06-1.14 ms and 3.46 ms.

## What did not help, and what was learned
* **Page faults on fresh memory dominate at 32 threads.** They cost about 4 µs each under contention,
  against 0.6 µs single-threaded, and v2 took 3700 faults per run. Remedies were all about touching less
  fresh memory: 4-byte residuals instead of 8-byte keys, no chunk waste, and phase-2 tables in the
  phase-1 scratch. That brought it to about 1650 faults.
* **`mmap`/`munmap` while other threads fault** made phase 2 take 3 ms (v2). Everything is now mapped once,
  before any thread starts.
* Things that were neutral or worse:
  * `MADV_POPULATE_WRITE`.
  * Transparent huge pages: 2 MB zeroing per first touch, and threads wait on each other.
  * A tree spawn, where one delayed node delays its whole subtree.
  * A load factor of 2/3 instead of ≤ 1/3 (phase 2 about 1.5x slower).
  * A 4 MB sketch instead of 2 MB.
  * Caching the 64-bit key per row instead of recomputing it (more fresh memory).
* 16, 24 or 32 threads give the same time within the noise. On this loaded machine, new threads often
  start 0.4-0.9 ms late; the dynamic morsel and task assignment absorbs this.
* **Not done** (expected gain about 5-10 % at 32 threads): storing rows whose SearchPhrase is the empty
  code as a separate (u, m) stream with W = 2 residuals; and starting threads before the store is opened.

## CATALOG.md: missing or unclear
* There is no frequency statistic for high-cardinality columns. `hist` exists only when ncodes ≤ 65536,
  so UserID and SearchPhrase have none. A top-k (heavy hitters) list, or a per-code count array as an
  optional fact, would allow exact pruning for top-k GROUP BY queries without a sketch pass.
* There is no "max code actually used" fact. For `for` columns, ncodes = max-min+1 is documented; that
  codes are below ncodes has to be checked through the zone maps.
* It does not say which widths a `sdict` column can have (1/2/4 per the table; `store.h` would also accept 8).
* It does not say which encodings TIMESTAMP columns can use (the dev store uses `for`; is `dict` possible?).
  The program handles both.
* Performance guidance does not mention that first-touch faults on *anonymous* memory, not only on the
  mapped store, are the main cost of a materialising algorithm at 32 threads, nor that `store.h`'s single
  `MAP_SHARED` mapping can be pre-populated with `MADV_POPULATE_READ` (measured: no gain).
