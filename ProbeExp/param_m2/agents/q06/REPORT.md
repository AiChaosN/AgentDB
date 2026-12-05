<!-- Written by the P2 (Fable 5.2) param q06 agent; the harness did not let the sub-agent create this file, so the coordinator saved it verbatim from the agent's final message. -->

## Plan
`sum(l_extendedprice * l_discount)` over lineitem with a date range, a discount range and a quantity bound.

1. **Parameters.** Parsed to exact integers (days, hundredths), following DuckDB's string casts as probed with the oracle:
   - Decimals round half away from zero on the third fractional digit; exponents, `_` separators, a leading `+` and surrounding whitespace are accepted.
   - Dates accept `Y-M-D` with `-`, `/`, space or `\` separators, one-digit month/day, a `(BC)` suffix, negative years, `infinity` and `epoch`.
   - A string DuckDB rejects gives exit code 2 with nothing on stdout.
2. **Own catalog reader.** One `read()` of `catalog.txt`, picking the `store` line, the `table lineitem` line and four `col lineitem` lines. Only the columns the scan touches are mmapped.
3. **Shortcuts from catalog min/max.** An empty result prints `NULL` without mapping anything. A predicate that covers the whole value range is dropped, and its column is not mapped (quantity) or not compared (discount).
4. **Block list from the `l_shipdate` zone map.** Each block is skipped, scanned with no date test, or scanned with the date test. On SF1 a one-year range touches 75 of 367 blocks.
5. **Kernel.** AVX-512, 16 rows per step: byte and word compares into a mask, masked load of the price, two `vpmuldq` into 64-bit lanes, a flush to `__int128` per block. Eight variants (date × quantity × discount test) are compiled from one template. An any-match flag distinguishes `NULL` from `0.0000`.
6. **Generic kernel.** Decodes to int64 and sums `__int128` products, for any other widths.
7. **Scheduling.** The block list is cut into one contiguous range per thread; a thread scans its range front to back and then steals from the back of other ranges. Threads start as a binomial tree.
8. **Thread count.** Below 16 blocks, one thread per 8 blocks. Otherwise 6 threads, plus one per 64 blocks beyond 48, capped at `num_threads` and at one per physical core.
9. **Build and exit.** Static binary, no iostream, output via `write`, then `_exit`.

## Store facts and checks
As listed in the summary above. Catalog `min`/`max` and the zone map are trusted as loader-verified facts; the SIMD comparisons clamp parameters into the column's value range so narrow compares cannot wrap.

## Correctness testing
- Final binary: 144 sets × threads {1, 3, 32} = 432 runs, no mismatches; earlier passes on the same logic covered 284 and 124 sets.
- The sets include the default, random ranges, whole table, empty and inverted ranges, out-of-domain bounds, odd spellings, and strings DuckDB rejects.
- Generic kernel, forced on the development store in a dev build: 432 runs, no mismatches.
- `check.py`: `EXACT` for 8 sets at 1 to 1000 threads.
- One fix came out of this: DuckDB rejects a fraction in an exponent (`1.0e1.9`), which I initially accepted.

## Timings
The table in the summary. Single-thread breakdown for the default set, from an instrumented build:

| phase | time |
|---|---|
| args + catalog | ~12 µs |
| zone map + block list | ~4 µs |
| mmaps | ~9 µs |
| scan | ~256 µs (~95 µs once the pages are already mapped) |

The rest is the process floor and exit.

Wall time against forced thread count (min, µs):

| threads | 1 | 2 | 3 | 4 | 5 | 6 | 8 | 12 | 16 | 24 | 32 |
|---|---|---|---|---|---|---|---|---|---|---|---|
| default | 403–422 | 302–313 | 275–282 | 279–318 | 286–298 | 199–212 | 204–216 | – | – | – | – |
| full scan | 917 | – | – | 526 | 575 | 283 | 274 | 271 | 316 | 352 | 411 |

## The step between 5 and 6 threads
- **Measured:** wall time drops sharply at 6 threads although the in-process scan time barely changes (full scan 198 µs at 5 threads, 181 µs at 6).
- **Reproduced in a minimal program** (`dev/exitcost2.cpp`): the time from just before `_exit` to the parent's wait returning is about 130 µs with no helper threads and 21–30 µs when 5 helpers were alive at the same time. This holds whether they spin or sleep, and whether the parent blocks or spins. Short-lived helpers that never overlap do not trigger it.
- **Not verified:** my guess is that this kernel (Linux 7.0) defers address-space teardown past process exit once a process has had six threads alive together. I did not confirm the mechanism.
- **Consequence:** the thread rule uses 6 as its base because that measured best from about 19 blocks up. It is tuned to this machine and kernel; elsewhere it stays correct but may not be optimal.

## What did not help
- `MADV_POPULATE_READ` / `MAP_POPULATE`: 433–443 µs versus 444–502 µs by plain faults for a 24 MB column.
- `pread` into a buffer instead of mmap: 230–340 ns per 4 KB page, versus about 75–85 ns per page for faults.
- A private `open` + `mmap` per helper thread: less fault contention in a microbenchmark (75 vs 141 ns/page at 4 threads), but slower end to end (default 231 vs 204 µs, full scan 285 vs 274 µs). Dropped.
- Per-block dynamic scheduling from one atomic counter: full scan 490–510 µs at 32 threads.
- More than about 12 threads on SF1: see the grid.
- Extra idle threads only to trigger the cheap exit: no gain when they are short-lived.

## Not tried
- The orders-based row range (`o_orderdate` + `li_offsets` + `spread.*`). By reasoning, not measurement, it prunes about the same rows as the zone map, at the cost of mapping two more files.
- Starting helper threads before the catalog is read (perhaps 25 µs for non-empty results, at a cost for empty ones).

## Untested
- Stores larger than SF1. The thread rule beyond 367 blocks is an extrapolation.
- The shuffled-input store (CATALOG.md says it is byte-identical).
- Real stores with other column widths; the generic kernel was only exercised by forcing it.
- Exotic parameter spellings beyond those probed.

## CATALOG.md: missing, unclear or wrong
The five points in the summary, plus:
- §3.4 and §5 steer selective `l_shipdate` filters towards the orders route; for a pure lineitem query the `l_shipdate` zone map alone is sufficient and simpler.
- The "~20% of blocks for a one-year filter" figure in §5 is accurate (75 of 367).
