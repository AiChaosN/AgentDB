<!-- Written by the P1 param q06 agent; the harness did not let the sub-agent create this file, so the coordinator saved it verbatim from the agent's final message. -->

# q06: parameterized TPC-H Q6 on the AgentDB store

`SELECT sum(l_extendedprice*l_discount) FROM lineitem WHERE l_shipdate >= $1 AND l_shipdate < $2 AND l_discount BETWEEN $3 AND $4 AND l_quantity < $5`

Files: `q06.cpp` (self-contained), `build.sh` (`g++ -O3 -march=native -std=c++17 -pthread -static`), `test.py` (oracle sweep), `bench.cpp`/`rr.py` (fork/exec wall-clock benchmark, round-robin min/median).

### Plan
1. **Parameters with DuckDB cast semantics**, checked against the oracle:
   - Dates: `Y-M-D` with separators `-`, `/`, `.` or space; 1–2 digit month/day; optional time part; `(BC)`; `infinity`/`-infinity`. Invalid dates exit 1 with a conversion error, as DuckDB does.
   - Decimals: sign, `.5`, exponents (`1.5e1`), surrounding whitespace. Rounded to hundredths **half away from zero** (`0.025`→0.03, `-0.005`→-0.01, `24.005`→24.01). Values outside the DECIMAL(15,2) range give an error, as in DuckDB.
2. **Integer bounds:** the predicates become `dlo<=sd<=dhi`, `clo<=disc<=chi`, `q<=Q5-1`. Each bound is clamped to the column's catalog `[min,max]`. An empty range then gives NULL without a scan, and every bound fits the narrow storage type.
3. **Block plan from zone maps:**
   - Blocks whose `l_shipdate` zone misses the range are skipped.
   - Blocks fully inside the range never read `l_shipdate` (7 of 9 bytes per row).
   - The discount and quantity zone maps are used only when the predicate is narrower than the column's range.
4. **AVX-512 kernel**, 32 rows per step:
   - Masked compares on int8 discount, int16 quantity and int16 date produce a 32-bit mask.
   - Products use `vpmulld`, or `vpmuldq` when a product could exceed int32, into int64 lane accumulators.
   - A popcount counts matching rows, to tell NULL from 0.0000.
   - Arithmetic is exact integer in 1/10000 units, printed as DECIMAL(38,4).
5. **Threads:**
   - Count: at most `min(num_threads, 12)`, and at most one per 6 candidate blocks.
   - Start-up: threads start before the catalog is read, in a binary tree with stacks preallocated in one mmap. They wait for the plan, so the ~10 µs creation cost overlaps setup.
   - Work split: each thread owns a contiguous range of blocks and takes from its front. When it runs out, it takes from the back of the other ranges (packed lo/hi CAS).
   - Completion: a registration counter means threads that start after the work is gone are never waited for.
   - If the parameters alone make the result empty, no threads are started.
6. **Minimal store reader:** it parses only the `store`, `table lineitem` and 4 `col lineitem` lines of `catalog.txt`. It maps the 4 `.v` files with a size check, and only the zone maps it needs. The program ends with `_exit` after `fflush`.

### Store facts relied on, and how each is checked
| fact | use | check |
|---|---|---|
| `store format=adb1`, `table lineitem rows/block` | layout | must be present, else `ASSUMPTION VIOLATED`, exit 3 |
| 4 columns are `enc=int`, width ∈ {1,2,4,8}, `n == rows` | raw access | checked, else exit 3; `.v` size must equal `n*width` |
| widths sd=2, disc=1, qty=2, ep=4 | AVX-512 fast path | checked at run time; otherwise the general path (widen to int64, `__int128` sum) |
| column `min`/`max` | clamping; the bound `max|ep|·max|disc|·rows` picks int32 products / int64 lanes vs the `__int128` path | read per store; if absent, the type range of the width is used |
| zone maps (`zone=1`, exact per-block min/max) | block skipping; blocks that need no date test | used only if `zone=1` and `.z` size = nblocks·16; otherwise every block is scanned with every test |

No row-order or clustering fact is needed for correctness: zone maps are exact on any order, and a shuffled store just skips fewer blocks.

Tests, all `EXACT` against the oracle at 1/7/32 threads:
- About 75 random and extreme sets on `agent_sf1` and on `agent_sf1_shuf`.
- 27 sets on `agent_sf3` and 25 on `agent_sf10`, against the sf3/sf10 oracles.
- Test builds forcing the general kernel, the 64-bit multiply and no zone maps.

### Timings
Wall-clock of the whole process (fork to exit), warm cache, minimum of repeated runs. The machine was shared, with load 8–15.

| case | 32 threads | 1 thread |
|---|---|---|
| SF1 default | 275–315 µs | 430–445 µs |
| SF1 one month | 250 µs | 240 µs |
| SF1 all 7 years | 410 µs | 1.2 ms |
| SF10 default | 790–860 µs | 3.2–3.5 ms |
| empty by parameters | 130–150 µs | same |

The first version (stock `store.h`, dynamic link, 32 `std::thread`s, one atomic counter per block) took 1240 µs at 32 threads and 1010 µs at 1 thread on SF1 default, and 2250 µs on SF10. An empty static C++ process costs about 100 µs here.

Where the time goes:
- **Small scans:** dominated by populating page tables for the mmapped page cache, about 85 ns per 4 KB page. Populating the 8.4 MB of SF1 default single-threaded takes ~180 µs; scanning it afterwards takes ~90 µs.
- **SF10 and wide ranges:** memory-bandwidth bound at about 55–60 GB/s.

### What did not help
- **More threads:** 32 was 10–30% slower than 8–12. Thread creation costs about 7–10 µs each, and bandwidth and page mapping saturate beyond about 12 threads.
- **Dynamic scheduling:** a per-block atomic counter was slower than contiguous per-thread ranges.
- **Prefaulting:** `MADV_POPULATE_READ` per thread range (`adb::prefault`) was slower than letting the scan fault.
- **`pread`** into per-thread buffers: 1.5× slower than mmap.
- **Stock `adb::Store`:** construction took 0.6–0.8 ms. A copy that skipped unneeded columns still took ~120 µs; the 1-pass reader takes ~30 µs.
- **Dynamic linking:** 130 µs slower per run than `-static`.

### CATALOG.md: missing, unclear or wrong
- **Construction cost:** "< 1 ms" understates the problem; it is the largest cost of a sub-millisecond query, and there is no lazy or selective open.
- **Performance advice:** the recommended 32 threads and `prefault` were both slower here. The guide doesn't mention that page-table population (~85 ns/page) and thread start-up (~10 µs) dominate small scans.
- **min/max presence:** not stated whether `min`/`max` are always present for Int columns. `store.h` silently defaults them to 0, which would make clamping wrong.
- **Empty tables:** the behaviour of zone maps and min/max at n=0 is not specified.
- **Page-cache effects:** large-folio / PMD mapping of part of each file (nearly free to fault) varies with page-cache state and makes timings vary.
- **Parameter semantics (outside CATALOG):** string→DECIMAL rounding and accepted date spellings are undocumented; I took them from DuckDB through the oracle.
- **Overflow (not handled):** `__int128` can overflow only for sums of 2^31 products near 1e30, which needs values near the DECIMAL(15,2) limit. DuckDB would also raise an error there.
