<!-- Written by the E2 q06 agent; the harness did not let the sub-agent create this file, so the coordinator saved it verbatim from the agent's final message. -->

# q06 (TPC-H Q6): report

**Result:** EXACT on `agent_sf1`, `agent_sf1_shuf` and `agent_sf3`. All 11 synthetic edge-case stores pass at 1 and 32 threads.

**Best wall time per process** (`posix_spawn` + `waitpid`, warm cache, minimum of 30 runs, shared and noisy machine):

| store | 32 threads | 1 thread |
|---|---|---|
| SF1 | 166 µs (median ~185) | 332 µs (median ~360) |
| SF3 | 258 µs | 819 µs |

An empty static C program takes 71 µs on the same harness.

## Plan
1. **Open only the files that are needed.** I wrote a small `catalog.txt` parser in `q06.cpp`. It uses the same grammar and file layout as `store.h` and fills `adb::Column` objects, so `decode`/`get`/`zone_*` still work. It reads only the `table lineitem` and `col lineitem` lines and maps 5 files: `l_shipdate.v/.z`, `l_discount.v`, `l_quantity.v` and `l_extendedprice.v`. `adb::Store` maps all ~150 files and reads the catalog with `fgetc`, which took about 550 µs.
2. **Zone-map pruning on `l_shipdate`.**
   - Blocks whose [min,max] does not overlap [1994-01-01, 1995-01-01) are skipped. That leaves 75 of 367 blocks at SF1.
   - Blocks entirely inside the range skip the date test and never read `l_shipdate` (37 of the 75).
3. **AVX-512 kernel**, 32 rows per step:
   - The predicate is a `__mmask32`. The discount test is one unsigned byte compare, `(d-5) <= 2`. Quantity and date are int16 compares.
   - Products use masked `vpmulld` when 7·max|ep| < 2³¹ (`Narrow32`), and 64-bit `vpmuldq` otherwise (`Narrow64`).
   - Each block accumulates in int64 lanes; block sums go into an `__int128` per thread.
   - The result is exact fixed point in 1/10000 units, printed with 4 decimals.
4. **Generic fallback** for any other integer widths: `decode()` into int64, then exact `__int128` accumulation per row.
5. **Threads.**
   - Thread count: `T = round(sqrt(W·2.7µs / 6µs))`, capped by `<num_threads>`, where W is the number of qualifying blocks. This gives T=6 at SF1, 10 at SF3 and about 18 at SF10. A sweep at SF1 confirmed 6–8 as best.
   - Thread creation overlaps the store opening. Main first starts a "spawner" thread, which creates the other workers while main parses the catalog, maps the files and builds the block list. Workers wait on an atomic `TARGET`.
   - Worker stacks come from a static `.bss` array, so no stack `mmap` is needed.
   - Each worker owns a contiguous slice of blocks and steals from other slices when done.
   - Main waits on a published-blocks counter, then calls `_exit` without joining.
6. **`-static` linking** saves about 400 µs of dynamic-loader time.

## Store facts relied on
| fact | check / fallback |
|---|---|
| The 4 columns are `enc=int`; sd is `sql=DATE`; the others are `sql=DECIMAL` with `scale=2` | From the catalog; otherwise `ASSUMPTION VIOLATED`, exit 3 |
| `width` ∈ {1,2,4,8}, `n == rows` | From the catalog (exit 3); each `.v` file size must equal `n·width` (`fstat`, exit 2) |
| Widths sd=2, disc=1, qty=2, ep=4 for the fast path | Checked per store; any other widths use the generic `decode()` path |
| `l_extendedprice` `min`/`max` | Chooses int32 or int64 products and bounds the int64 block sum (`block_rows·7·max\|ep\| < 2⁶³`, otherwise generic `__int128`). If absent, the range of the column's width is used |
| `min`/`max` of sd, disc, qty | Only used to prove "no row qualifies" early |
| `l_shipdate` zone map, exact per-block min/max | Used only if `zone=1` and the `.z` size equals `nblocks·16` for this store's `block_rows`; exactness is an "(always)" format guarantee |
| Row order / clustering | Not relied on; unclustered data only makes more blocks "partial" |

- **Empty input:** SUM over no rows prints `NULL`. A sum of exactly 0 triggers an exact rescan to tell an empty set from a true zero.
- **Tests:** 11 generated stores, all passing at 1 and 32 threads. They cover:
  - wide widths, shuffled rows, no zone maps (generic path);
  - shuffled rows with zone maps;
  - `Narrow64`;
  - negative prices with `block_rows=1000`;
  - an empty result and a zero sum with qualifying rows;
  - a 5-row store and a 0-row store;
  - missing `min`/`max`.

## Timings (SF1, minimum, µs)
| version | 32 threads | 1 thread |
|---|---|---|
| v1: `adb::Store`, 32 `std::thread`s, dynamic linking | ~1500 | ~1100 |
| v2: own opener, static link, 4 blocks per thread | 420 | 262 |
| v3: sqrt thread model, AVX-512, user stacks | 195–209 | 340–360 (machine more loaded) |
| v4 (final): spawner overlapped with opening | 166 | 332 |

Where the time goes in the final version at SF1, 32 threads (about 170 µs):
- about 80 µs for exec until `main` starts;
- 9 µs to start the spawner;
- about 23 µs to open the store (24 syscalls);
- about 40 µs for main's share of the scan;
- about 28 µs for exit and page-table teardown.

The scan is about 60% page-table population of the mapped page-cache pages (about 45 ns per 4 KB page). The arithmetic is about 1 µs per block when the data is hot.

## What did not help
- **Parallel `MADV_DONTNEED`** of scanned ranges: +25 µs, because it triggers TLB-shootdown interrupts to the other threads.
- **Spawning threads as a tree:** no gain; the kernel serialises thread creation.
- **2 MB-aligned mappings or `MADV_HUGEPAGE`:** the page cache does not use 2 MB pages here, so the number of faults did not change.
- **`MADV_POPULATE_READ`:** same per-page cost as faulting.
- **`openat` relative to the lineitem directory:** no measurable change (kept).
- **`-ffunction-sections -Wl,--gc-sections`:** no change.
- **More than about 10 threads**, at both SF1 and SF3.
- **Zone maps on `l_discount`/`l_quantity`:** never prune on this data, so I dropped them.

## Gaps in CATALOG.md / store.h
1. **Opening the store is expensive.** CATALOG says `adb::Store` construction takes "< 1 ms", but it was about 550 µs here (it maps every file and reads the catalog byte by byte with `fgetc`). There is no way to open only some tables or columns.
2. **The thread advice is counterproductive for small scans.** Thread creation costs about 6–10 µs per thread and is serial, which the guide doesn't mention. The "~1 ms at 32 threads" claim doesn't say whether process start-up and store opening are included.
3. **"Page faults … cheap" understates the cost.** Page-table population is the largest part of a warm-cache scan, and unmapping at exit is serial (about 20 ns per page).
4. **store.h `data<T>()` / `fail()` call `abort()`.** On a width mismatch the program dies with SIGABRT instead of exit 3, so programs must check `width` themselves first.
5. **CATALOG doesn't say whether `min`/`max` are always recorded** for Int columns.
6. **The output format for a NULL aggregate is unspecified.** The oracle prints `None`, which `check.py` cannot compare as a DECIMAL.
7. **The §1 quick-start snippet has an error:** it uses an undefined `n`.
