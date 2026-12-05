# q18 — REPORT (query compiler, parameterized template, store `agent_sf1`)

## Verdict
`EXACT` on the development store for every parameter set tried: 66 thresholds x {1, 32} threads = 132 runs
(`test.sh`: default 300, negatives, 0, boundaries such as 299.99 / 300.00 / 300.01 / 326.99 / 327 / 327.01, values above
every order total, +-9999999999999.99, spellings `+5`, `5.`, `.5`, `1e2`, `300.005`), plus 72 runs of four test builds
that force the fallback code paths (`test_paths.sh`). Output is identical for 1, 2, 3, 5, 8, 16, 32, 64, 200 threads
and over 200 repeated runs per setting.

Not verified (no such store available to me): behaviour and speed on the 3x / 10x / shuffled stores, a store where a
fact is really absent (the fallbacks were only exercised through `-DFORCE_PATH=n` builds on the dev store), and the
`ASSUMPTION VIOLATED` exits.

## Plan
`o_orderkey` is the key of orders and `c_custkey` of customer, so each group is one orders row with >= 1 lineitem;
the answer is the top 100 of the orders with `sum(l_quantity) > $1` by (o_totalprice DESC, o_orderdate, o_orderkey).
`orders.li_offsets` gives each order's contiguous lineitem range, so there is no hash table and no join.

1. **Count pruning.** An order with k lineitems has sum <= k * max(l_quantity) (catalog stat), so only k in
   [klo, khi] can qualify (general in the sign of max and of $1). $1 = 300 -> k >= 7 -> 1/7 of the orders.
   If the range is empty the program prints nothing without touching data.
2. **Sample** (first max(8192, rows/64) orders, capped at 65536, early exit after 64 hits) estimates how many orders
   qualify and picks the route. It only steers speed.
3. **Route P** (estimate >= max(400, sqrt(rows)/3)): one AVX-512 pass over `o_totalprice` only. A seed cut (smallest of
   16 lane maxima over the first rows/32 prices) lets ~0.1 % of rows into per-thread buffers; a full buffer is
   compacted to its best 256, which raises that thread's cut, so the logic is exact for any data. Every order with
   price > max(thread cuts) is then known; the best 256 of them, in output order, are evaluated with two `pread`s
   each until 100 qualify. Fewer than 100 found (and not all rows covered) -> route G from scratch.
4. **Route G**: morsels of 16384 orders; AVX-512 prefilter on the count range (compress into a candidate list),
   then the order's quantities are summed (one masked 16-lane load for 16-bit quantities). Each thread keeps a
   top-100 heap; once it is full the thread tests `o_totalprice >= its 100th price` first, and that bound is shared.
5. **Output**: the <= 100 rows read o_orderkey, o_orderdate, o_custkey_row and c_name with `pread`
   (c_custkey = pk_base + row when the customer key is dense).
6. **Fixed costs** (they are most of a 0.4 ms process): static link; catalog read with one `read()` and only the
   3 tables / 8 columns needed parsed; files opened and mapped lazily (8 instead of ~150); threads from a spawn
   tree, count chosen from the table size (6 for route G, 2 for route P at SF1); `_exit` instead of unmapping.

Parameter: `CAST($1 AS DECIMAL(15,2))` semantics of DuckDB reproduced (sign, optional fraction, exponent, digits
beyond the second round half away from zero; not a DECIMAL(15,2) -> message and exit 2, as DuckDB raises an error).

## Store facts relied on, and how each is checked at run time
| fact (read from the store's catalog) | used for | if it does not hold |
|---|---|---|
| `orders pk=o_orderkey, pk_unique=1`; `customer pk=c_custkey, pk_unique=1` | one group per orders row | `ASSUMPTION VIOLATED`, exit 3 (DATA.md guarantees it) |
| `orders li_offsets=1`, `lineitem clustered_by_order=1`, column `li_offsets` int32, n = rows+1, `sorted=1`, `ref=lineitem`; data check `off[0]==0`, `off[rows]==lineitem.rows` | CSR ranges (fast path) | general path: sums per order via `l_orderkey_row` (if `fk_valid.l_orderkey=1`, row ids range-checked) or a hash table on `l_orderkey`; exact 128-bit sums |
| `fk_valid.o_custkey=1`, `fk_rowid.o_custkey` -> int32 column with `ref=customer` | customer of an order | general path with a hash table on c_custkey (orders without customer dropped); row ids of the printed rows are range-checked |
| `l_quantity` `min`/`max` present | count pruning; proof that int64 sums cannot overflow (max abs x rows < 2^62) | general path |
| `orders order=o_orderdate,o_orderkey` and `o_orderdate sorted=1` | tie on price decided by row number; needed for route P | route G only, ties decided by the real date and key. Also re-checked on the printed rows with their real dates/keys, exit 3 on a contradiction |
| `customer pk_dense=1`, `pk_base` | c_custkey without a read | c_custkey read from its column |
| `enc`, `width` of every column | typed kernels | dispatched: quantity and price in 1/2/4/8 bytes (SIMD only for 4-byte price, 16-bit quantity), c_name in any string encoding; numeric column not `enc=int` -> exit 3 |
| fewer than 2^31 rows per table (format property) | 32-bit row ids | - |

## Timings (dev store, whole process fork+exec..exit, stdout to /dev/null, min / median of 400 runs)
Machine shared and loaded (load average 6-9) while measuring.

| $1 | route | 32 threads | 1 thread |
|---|---|---|---|
| 300 (default) | G, k >= 7 | 0.38 / 0.47 ms | 0.92 / 1.12 ms |
| 313 | G | 0.35 / 0.42 | 0.90 / 1.03 |
| 290 | G, k >= 6 | 0.48 / 0.55 | 0.95 / 1.11 |
| 285 | G, k >= 6 | 0.48 / 0.58 | 0.86 / 0.98 |
| 250 | P | 0.39 / 0.44 | 0.40 / 0.46 |
| 150, 0, -5 | P | 0.37 / 0.43 | 0.40 / 0.45 |
| 350, 100000 (empty) | G, offsets only | 0.23 / 0.28 | 0.32 / 0.39 |

For scale: an empty static program costs 0.07 ms here. First correct version (store.h as published, heap top-k over
all orders, mmap everywhere, 3 threads): 0.92 ms at 32 threads and 1.5 ms at 1 thread for $1 = 300; 0.90 / 0.99 for 0.

Where the time of the default goes (phase timers of single instrumented runs, `./build.sh -DTIMING`, so they do not
add up exactly to the minimum above): process start 0.07, catalog 0.03, opens+sample 0.03, scan 0.2-0.3, output 0.05.
Page faults are the largest single item: a micro-benchmark gives ~1.1 us per 64 KB, i.e. about 0.3 ms of CPU for
the 18 MB of offsets and quantities, spread over the 6 threads.

## What did not help
- `MAP_POPULATE` / `MADV_POPULATE_READ` (`adb::prefault`): same 16-page fault path, 0.11 ms per 6 MB either way.
- Reading a column with `read()` into a buffer: 1.5 ms per 6 MB.
- Parallel `pread`s for evaluation and output (7 threads on the same files): no gain at all, so they are serial.
- More threads: 15 or 30 at SF1 were slower than 6-7 (starting a thread costs roughly 30 us); 3 threads for route P
  were no better than 2.
- A heap for the price pass: the pass took 0.25 ms with a 256-entry heap and 0.15-0.17 ms with the seeded buffer.
- mmap for the <= 100 output rows: a fault per row and column (~1 us) versus ~0.2 us per `pread`.
- SIMD order sums gave little (1-thread total for $1 = 300 went from 1.1 to 0.9 ms together with other small
  changes); the scan is bound by memory and page faults.

## Tuning constants (speed only, never the result)
`ROWS_PER_THREAD_G = 250000`, `ROWS_PER_THREAD_P = 750000`, the route gate `max(400, sqrt(rows)/3)` and the
candidate depth 256 were chosen from measurements on the dev store. The sqrt scaling of the gate for larger stores is
an extrapolation I could not test; a wrong guess costs one extra price pass or a slower route, not correctness.

## CATALOG.md / store.h: missing, unclear, wrong
- `examples/q6.cpp` is referenced but not available.
- "Construction takes < 1 ms (~150 mmap calls)" is true (0.15-0.3 ms) but for this query that is as much as the
  whole remaining work. store.h has no way to open only some columns, and reads the manifest with `fgetc`.
  I extended it (`q18store.h`: lazy `map()`, column filter, one `read()`), which brought it to ~0.03 ms.
- The performance guide calls page faults "cheap with a warm page cache". Measured: ~1.1 us per 64 KB, i.e. 0.33 ms
  for the 18 MB this query touches, more than the computation. For scattered lookups `pread` is ~5x cheaper than
  a fault; the guide does not mention it.
- No statistic on lineitems per order (max fan-out). With it, "threshold >= max fan-out x max quantity" would be an
  immediate empty answer; now it needs a pass over `li_offsets`.
- `Column::min/max` default to 0 when the catalog line has none, and only `props` tells the difference; the doc
  does not say whether min/max are always present for Int columns (I check).
- §3 says the orders row order is `o_orderdate, o_orderkey`; it does not say explicitly that the fact `order` is the
  complete sort key (ties fully ordered). I rely on that reading and re-check it on the printed rows.
- Whether `li_offsets` `sorted=1` is recorded for every store is not stated ("non-decreasing" is marked always); I
  require the flag.
- Nothing wrong found in the documented encodings, facts or values for the columns this query uses.

## Files
`q18.cpp`, `q18store.h` (extended copy of store.h), `build.sh`; helpers `test.sh`, `test_paths.sh`, `bench.cpp`
(process timer); `timeline.log`.
