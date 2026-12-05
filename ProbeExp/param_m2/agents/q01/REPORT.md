<!-- Written by the P2 (Fable 5.2) param q01 agent; the harness did not let the sub-agent create this file, so the coordinator saved it verbatim from the agent's final message. -->

## Plan
- **Store access:** `q01.cpp` has its own minimal reader of `catalog.txt` (grammar of CATALOG §7). It maps only the seven lineitem columns the query needs and reads three small zone maps. `store.h` is not included.
- **Morsels:** zone-map blocks of lineitem, claimed four consecutive blocks at a time from an atomic counter.
- **Filter:** the `l_shipdate` zone map classifies each block.
  - `zone_min > cutoff`: skipped.
  - `zone_max <= cutoff`: no row filter, and `l_shipdate` is not read.
  - Otherwise: row filter.
  - Column min/max give an immediate empty result or "everything qualifies".
- **Grouping:** key is (returnflag byte, linestatus byte). If both zone maps are constant for a block, neither column is read.
- **Kernels** (AVX-512, 8 rows per step, 64-bit lanes, exact integers, accumulators in registers):
  - `kernel_plain`: one group, no filter.
  - `kernel_n<2>` and `kernel_n<4>`: groups are discovered on the fly; group 0 is computed as total minus the others.
  - `kernel_masked`: tails and more than four groups, falling back to scalar beyond 12 groups.
  - Lane sums are flushed at most every 16384 rows into `__int128` totals.
- **General path:** scalar `__int128` with overflow detection, used when widths or value ranges do not meet the fast-path conditions.
- **Threads:**
  - Count is `min(num_threads, sqrt(blocks to scan))`.
  - Threads are created as a binomial tree on stacks from one preallocated mapping.
  - Threads are never joined: main waits on a completed-items counter, then prints and calls `_exit`.
- **Build:** static link (`-static`).
- **Output:** decimals printed from integers at scales 2, 2, 4, 6; averages are `sum / count / 100` in long double, printed in shortest round-trip form.

## Store facts relied on and how they are checked
| fact | use | check / fallback |
|---|---|---|
| `store format=adb1`, lineitem `rows`/`block`, the seven `col` lines | reading | missing or unexpected: `ASSUMPTION VIOLATED`, exit 3 |
| `.v` size is `n*width`, `.z` size is `nblocks*16` | mapping | `fstat`; mismatch exits 2 |
| CHAR(1) is `enc=char1 width=1`; decimals are `enc=int`, `sql=DECIMAL`, `scale=2`; `l_shipdate` is `enc=int`, `sql=DATE` | value interpretation | checked; else exit 3 |
| `l_shipdate` zone map (`zone=1`) | skip block / drop filter | if absent, every block is row-filtered |
| `l_shipdate` column `min`/`max` | empty result / no filter | used only if present |
| `l_returnflag`, `l_linestatus` zone maps | single-group blocks | used only if present and `min == max` in 0..255; else bytes are read |
| `l_quantity` int16 with min ≥ 0; `l_extendedprice` int32 with min ≥ 0 and max ≤ 42949672; `l_discount` int8 in 0..100; `l_tax` int8 with min ≥ 0; `l_shipdate` width 2 or 4 | AVX-512 path cannot overflow | all read from the catalog; otherwise the scalar path |

- The cutoff is clamped to the stored integer type, so any valid date works.
- Aggregates at or beyond 10^38 or 128 bits exit 3.
- An invalid date exits 2.

## Timings (SF1, whole process, warm cache, min of 60–80 runs, shared machine with load 2–15)
- **Default cutoff by thread count:** 2.29 ms (1), 1.46 (2), 1.57 (4), 0.62 (8), 0.52 (16), 0.52 (32).
- **Other cutoffs:** see the table in the summary above.
- **Process floor:** 0.12–0.14 ms (the empty-result run).

**What helped:**
- Tree spawn on preallocated stacks: 0.96 → 0.80 ms at 32 threads.
- Register-only 2- and 4-group kernels: the first version kept accumulators in memory and ran at about 0.9 ns/row on mixed blocks. Single-thread time went from 3.8 to about 2.3 ms.
- Claiming four consecutive blocks: about 0.68 → 0.57 ms at 32 threads, with fewer colliding faults.
- Minor: sqrt thread count, no join, selective catalog reader, static link.

## What did not help
- **`pread` of each block into a per-thread buffer:** 2.8–3.0 ms vs 2.5 at one thread; 1.1 ms vs 0.75–0.89 at 32.
- **`MADV_POPULATE_READ` per block from each worker** (the CATALOG §5 suggestion): 1.95 ms vs 0.80 at 32 threads, with kernel time about 8x higher.
- **Populating everything in main:** 0.9 ms serial, though the scan afterwards takes only about 0.2 ms at 32 threads.
- **`MADV_HUGEPAGE`:** no change in a micro-test.
- **More threads than about sqrt(blocks):** at SF1, 32 threads was slightly slower than 12–24.

## Testing
- **Development switches** in the source (never set by `build.sh`): `FORCE_GENERAL`, `TEST_NOZONE`, `TEST_SD32`, `TEST_NO_KN`, `TEST_NO_PLAIN`, `TEST_MAXG`, `THREAD_FACTOR`, `CLAIM`, `TIMING`.
- **Variants run:** eight variant builds, covering the scalar path, no zone maps, int32 ship dates on a widened copy, each fallback kernel, and many threads. All matched the oracle on 62 dates at 1 and 32 threads.
- **Limits:**
  - Only the SF1 store was used.
  - The int32-date kernels and the paths for more than 4 or 12 groups ran only through those switches.
  - Stores with negative or wide decimals take the scalar path, which is correct but slow.
- **Memory:** file mappings plus 256 KB of stack per worker.

## CATALOG.md: missing, unclear or wrong
1. §5 `adb::prefault` advice was counter-productive here at block granularity from many threads.
2. §2 overflow guidance omits `sum(ep*(1-disc)*(1+tax))`: units of 1e-6, about 1.1e17 per group at SF1, past int64 near SF 80.
3. Zone maps on `l_returnflag`/`l_linestatus` are listed but their main use is not: about half the blocks are single-group and most of the rest have two groups.
4. `store.h` has no selective or lazy open. I avoided it rather than measuring its constructor; the "< 1 ms" claim would be comparable to this query's whole 0.5 ms.
5. §7 lists `min= max= zone=` as optional without saying when they are absent; §4 does not say whether char1 min/max and zone values are unsigned.
6. `examples/q6.cpp` is referenced but not available.
7. The cost of thread creation relative to the scan is not mentioned; at SF1 it dominates this query at 32 threads.
