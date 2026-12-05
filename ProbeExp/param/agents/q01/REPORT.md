<!-- Written by the P1 param q01 agent; the harness did not let the sub-agent create this file, so the coordinator saved it verbatim from the agent's final message. -->

## q01 — TPC-H Q1 template (`l_shipdate <= $1`) on an AgentDB store

Build: `./build.sh` (g++ 11.4, `-O3 -march=native -std=c++17 -pthread -static`). Usage: `./q01 <store> <threads> <YYYY-MM-DD>`.
Files: `q01.cpp`, `store.h` (copy of `published/store.h` with a lazy `Store(dir, table, cols)` constructor and a bulk catalog read).

### Plan
1. **Open**: a small catalog reader parses only the `store`, `table lineitem` and `col lineitem` lines. It maps only the 7 needed `.v` files and the `.z` zone maps of `l_shipdate`, `l_returnflag` and `l_linestatus`: 10 mmaps instead of about 150. If any of the 7 columns is not `int` or `char1` (for example dictionary-encoded flags), it falls back to the store.h reader.
2. **Block list**: blocks with `zone_min(l_shipdate) > cutoff` are dropped. Threads used = `min(num_threads, ceil(#blocks/12))`.
3. **Scheduling**: each thread owns a contiguous range of the block list, so threads fault on separate page-table pages. A thread that finishes its range steals blocks from the other ranges. Threads are started as a binary tree with pthreads, on stacks cut from one preallocated mapping.
4. **Per block (fast path)**: AVX-512, 8 rows per step in 64-bit lanes. `dp = ep*(100-d)` and `ch = dp*(100+t)` are computed with `vpmuldq` as exact integers (units of 1e-4 and 1e-6).
   - If `zone_max(shipdate) <= cutoff`, there is no date test and `l_shipdate` is not read.
   - If `zone_min == zone_max` for both flag columns, the block is one known group: flags are not read and no masks are used.
   - Otherwise the candidate groups are the groups this thread already knows whose bytes lie inside the block's flag zones. A flag column whose zone holds a single value is not read. Up to 4 groups are handled per pass with masked adds.
   - **Coverage check**: the sum of group counts must equal the number of qualifying rows. If it does not, a scalar scan finds the new (rf, ls) pairs, and those groups get one more pass. A mismatch after that exits 3. So the set of groups is found from the data and is never assumed.
   - Per-block int64 lane sums go into per-thread `__int128` totals. The totals are merged and sorted by (rf byte/code, ls byte/code), which is the VARCHAR byte order.
5. **Generic path** (any int widths, char1 or dict flags, no zone maps, or value ranges that could overflow the fast path): a scalar loop over `decode()`d blocks with `__int128` sums and overflow checks. If 128 bits are exceeded it prints `ASSUMPTION VIOLATED` and exits 3; DuckDB itself errors much earlier.
6. **Output**: DECIMAL sums are printed as exact scaled integers (scales 2/2/4/6). AVGs are `sum/100/count` in long double, printed with `%.17g`. Then `_Exit(0)`.

### Store facts relied on, and how each is checked
| fact | use | check |
|---|---|---|
| `enc`/`width` of the 7 columns (int widths 2/2/4/1/1, `char1` flags) | choose the SIMD fast path | read from the catalog; anything else → generic path (dict flags → store.h reader) |
| min/max of `l_extendedprice`, `l_discount` | `\|ep\|·\|100-d\| < 2^31` makes the 32-bit `vpmuldq` operands exact | computed at run time from the recorded min/max; if it fails → generic path |
| `block` (rows per block) | lane accumulators cannot overflow | fast path only if `block <= 2^20` |
| zone maps (`.z`, exact per-block min/max) of shipdate, returnflag, linestatus | skip blocks, skip the date test, skip reading flag columns, pick candidate groups | used only if present (`zone=1`) and covering every block (geometry checked, else exit 3); without them every row is tested |
| `n == rows` for every column | row alignment | checked, else exit 3 |
| groups present in a block | — | never assumed: verified per block by the count coverage check |

Nothing is taken from the development data: no hard-coded row count, date, flag value or group set. The cutoff is clamped to the int16 range of the column, so dates outside the data (or outside int16) select everything or nothing.

### Validation
- **SF1 development store**: 26 dates × threads 1/2/7/32 × fast path, generic path and store.h-reader path, all `EXACT`. The dates include:
  - the boundaries 1992-01-01/02, 1995-06-16/17/18 and 1998-11-30/12-01/12-02;
  - 0001-01-01, 1879, 1900, 2059 and 9999-12-31;
  - a leap day and 12 random dates.
- The shuffled SF1 store gives byte-identical output.
- **SF3 and SF10 stores** compared with DuckDB (`duck_sf3.duckdb`, `duck_sf10.duckdb`): all `EXACT`, at 1 and 32 threads.
- **Hand-built synthetic adb1 stores** compared with DuckDB, all `EXACT`:
  - 15 groups, negative values, random row order (several passes plus group discovery);
  - clustered data with a tail that is not a multiple of 8;
  - int32/int64/int16 widths with no zone maps (generic path);
  - dictionary-encoded flags;
  - `ep*(100-d)` beyond int32 (generic fallback);
  - an empty table and a 5-row table.

### Timings (whole process, warm cache, min of 20–25 runs, machine shared with other agents)
| store | params | 32 threads | 1 thread |
|---|---|---|---|
| SF1 | default 1998-09-02 | **0.73 ms** | **2.35 ms** |
| SF1 | average of 6 dates (incl. default) | 0.57 ms | 1.44 ms |
| SF10 | average of 1998-09-02, 1995-06-17 | 8.5 ms | 24 ms |

`/bin/true` measured the same way takes 0.22 ms.

**Where the time goes** at SF1 with 32 threads: exec about 0.2 ms, open about 0.06 ms, scan about 0.4–0.5 ms. The scan is limited by page faults on the mmapped files (about 0.8 ms of CPU single-threaded for about 54 MB) and by memory bandwidth (SF10 at 32 threads runs at about 65 GB/s).

**What helped** (SF1, default date, 32 threads):
- Tree-shaped thread start on preallocated stacks: 1.79 ms → 1.43 ms.
- Static linking, which removes about 0.4 ms of dynamic loading: → 0.97 ms.
- Contiguous per-thread block ranges instead of one shared atomic counter: → 0.77 ms.
- The small catalog reader (open went from 0.15–0.19 ms to 0.06 ms): → about 0.70 ms.
- Choosing the thread count from the amount of work: small date ranges run 30–40% faster.
- Not reading `l_linestatus` where its zone is constant: the scan of the early, multi-group blocks is 14% faster.

### What did not help
- `MADV_POPULATE_READ` prefaulting, per block or per thread range: 30–60% slower than plain lazy faults with kernel fault-around.
- `MADV_HUGEPAGE` and 2 MB-aligned file mappings: the page cache gives no huge-page mappings (`FilePmdMapped: 0`).
- Using all 32 threads on SF1-sized work: about 8–24 blocks per thread is best, because starting a thread costs about as much as scanning a few blocks.
- The SIMD kernel is not the bottleneck: with page tables already populated, one thread scans at about 50 GB/s.

### CATALOG.md gaps / issues
- It does not say whether every Int/Char1 column has a zone map. Zone maps are marked as a fact via `zone=1`, but nothing says when a column has none. The program handles both cases.
- The value set of the flag columns is not recorded, only min/max/ndv. A list of distinct values for small Char1 columns would remove the need for group discovery.
- `Store` construction maps every file of every table (about 150 mmaps plus a character-by-character `fgetc` parse). That costs 0.15–0.2 ms, which is 20–25% of a 32-thread Q1 at SF1. store.h needs a lazy or per-table open.
- The performance guide does not cover process-level costs, which dominate at SF1: static linking (−0.4 ms), thread start cost and page-fault cost. The `prefault` advice in §5 made this query slower.
- `examples/q6.cpp` is referenced but not available to query agents.
- §2 says int64 is enough for `Σ ep*(100-d)`. With DATA.md's 13-digit decimals that is not true in general; it holds only under the observed min/max. CATALOG.md should say that the recorded min/max are the way to prove such bounds.
