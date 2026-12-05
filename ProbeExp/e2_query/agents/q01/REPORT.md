<!-- Written by the E2 q01 agent; the harness did not let the sub-agent create this file, so the coordinator saved it verbatim from the agent's final message. -->

## Files
- `q01.cpp`: the program.
- `store.h`: a local copy of the published header with these changes (each marked `q01:`):
  - an optional `want(table, column)` filter. Rejected catalog lines are skipped before they are split into tokens, and only wanted columns are mmapped.
  - `catalog.txt` is read with a single `read()`.

  Without the filter it behaves like the published header.
- `build.sh`: `g++ -O3 -march=native -std=c++17 -pthread -static`. Static linking saves about 0.35 ms per run.

## Plan and optimisations
1. **Map only the 7 lineitem columns Q1 reads.** Opening the store this way takes 0.07–0.12 ms instead of about 0.6 ms.
2. **Work split.** Each thread starts on its own contiguous range of 16384-row blocks. When its range is finished, it takes blocks from other threads' ranges through an atomic cursor per range.
3. **`l_shipdate` zone map.** If the block minimum is after the cutoff, the block is skipped. If the block maximum is on or before the cutoff, every row qualifies and the date column is not read. Otherwise each row is tested.
4. **Constant key columns.** If a block's zone map shows `l_returnflag` or `l_linestatus` with min equal to max, that column is not read for the block. On SF1, 175 of 367 blocks have both constant and 173 more have a constant linestatus, which cut the bytes read per row from about 10 to about 8.6.
5. **AVX-512 kernel.** The group key is `returnflag<<8 | linestatus`.
   - The first pass over a block computes, all in registers: the sums for k0 (the first qualifying row's key), the sums over all qualifying rows, and the smallest and largest other key.
   - If those two keys are equal, there is exactly one other group, and its sums are the total minus k0's. This handles the usual two-group blocks in one pass.
   - Otherwise one more pass runs per remaining key, in ascending order.
   - Products are exact. Each block is summed in int64, then added to 128-bit totals in a 16-entry table on the worker's stack.
6. **Software prefetch** (2048 rows ahead) is turned on only when there are 4 threads or fewer.
7. **Threads** are started as a binary tree (thread t starts threads 2t+1 and 2t+2) on stacks carved from one mmap. Worker threads never call malloc.
8. **Fallbacks.**
   - A scalar kernel runs without AVX-512, or for other widths after `decode()` into int64 buffers.
   - A 128-bit per-row kernel with overflow checks runs when the widths make int64 block sums unsafe. If even 128 bits would overflow, the program exits with code 3.
9. **Output.** DECIMAL sums are exact integers printed with 2, 2, 4 and 6 decimals. Averages are computed in long double and printed with `%.17g`. Rows come out in byte order (char1) or code order (dict).

## Store facts relied on and checks
- **Formats.** The program checks `enc=int` with width 1, 2, 4 or 8 for the five numeric columns, `n == rows` for all seven columns, DECIMAL scale absent or 2, and char1 or 1-byte dict for the two keys. Any failure exits with code 3. The AVX path runs only for widths (2, 2, 4, 1, 1).
- **Zone maps** (exact per-block min/max, CATALOG §4) for shipdate and the two key columns. They are used only if present with matching block size and block count.
- **Key-column min/max** only set the size of the group array. A value outside the range goes to an "invalid" slot, which produces ASSUMPTION VIOLATED with exit code 3. I tested this by editing a synthetic catalog.
- **Overflow limits** come from the storage widths, not from data values.
- **Testing.**
  - The four development stores were checked with check.py.
  - A synthetic-store generator in my scratchpad writes the documented format. It covered random dates (most blocks need per-row tests), sorted dates, up to 18 groups per block, negative decimals, int64 widths, and row counts that are not multiples of 16 or 16384.
  - Every build variant (AVX, no-AVX, forced generic, forced 128-bit) at 1, 3 and 32 threads matched a Python reference on all of these.

## Timings
See the table above.

How SF1 improved:

| step | 32 threads | 1 thread |
|---|---|---|
| scalar per-row scatter | 2.6 ms | 18.4 ms |
| AVX-512 per-key passes | 2.1 ms | 3.6 ms |
| static linking + mapping only the 7 columns | 1.44 ms | 2.9 ms |
| range stealing + tree thread start on preallocated stacks | 0.97 ms | — |
| no per-thread heap allocation | 0.63 ms | — |
| skipping constant key columns (SF10 32 threads: 11.5 → 9.9 ms) | — | 2.4 ms |
| total-minus-k0 single pass | — | 2.0 ms |

## What did not help
- **Prefaulting each block with `MADV_POPULATE_READ`:** slower at every thread count (32 threads: 1.34 → 2.6 ms).
- **`MAP_POPULATE` for single-thread runs:** slower (SF1: 2.3 → 2.8 ms).
- **`MADV_DONTNEED` after each block,** to make process exit cheaper: much slower (0.66 → 1.65 ms at 8 threads). The likely cause is TLB shootdowns.
- **Software prefetch at 32 threads:** no effect either way.
- **More than about 8 threads on SF1** under the current load: no gain. The program still uses `min(T, nblocks)` threads.

## CATALOG.md gaps
1. **Opening the store is costly for short queries.** "< 1 ms" is true, but at about 0.6 ms it is the largest fixed cost of a 0.6 ms query, and `store.h` has no way to map only some columns.
2. **§5's prefault advice** (`adb::prefault` per worker, or `populate=true`) was slower in every configuration I measured. Plain lazy page faults were best.
3. **Constant columns need not be read.** When a block's exact zone-map min equals its max, the column can be skipped. §5 does not mention this, and it is a large win for group keys on clustered data like Q1's.
4. **Overflow advice is incomplete.** It covers only the discounted-price sum. Q1's charge sum overflows a whole-table int64 at about SF40 (about 2.4e18 at SF10).
5. **No value list for small Char1 columns.** Only min, max and the count of distinct values are recorded, so group arrays must cover the full byte range (19×11 slots for 3×2 real groups).
6. **`examples/q6.cpp`** is referenced but not available to query agents.
7. **Minor `store.h` issues.** `parse_enc` silently treats an unknown encoding as FixStr, and `parse_sql` treats an unknown type as Offsets. The catalog also does not say whether `scale=` is always present on DECIMAL columns; the program accepts it missing and treats that as 2.
