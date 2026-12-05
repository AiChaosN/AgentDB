<!-- Written by the B4 h1 agent; the harness did not let the sub-agent create this file, so the coordinator saved it verbatim from the agent's final message. -->

**Query:** `sum(AdvEngineID), count(*), avg(ResolutionWidth), count(DISTINCT UserID) WHERE EventDate BETWEEN $1 AND $2`. Files are `h1.cpp` and `build.sh`. The build is `g++ -O3 -march=native -std=c++17 -pthread -static`.

**Plan**
1. Convert both dates to a code range `[dlo, dhi)`, which works for both integer encodings. If `$1 > $2` or the range is empty, print `NULL 0 NULL 0`.
2. If EventDate has a histogram, the exact count is the sum of `hist[dlo..dhi)`. A count of 0 returns the empty answer at once.
3. If every row matches, answer from the store's facts with no scan: the `sum` facts, `nrows`, and UserID's `ndistinct`. The default parameters take this path.
4. If only some rows match:
   - If EventDate is globally sorted, one binary search finds the rows.
   - Otherwise, if `sort_key` starts with `CounterID,EventDate` and CounterID is sorted, split the table into CounterID runs (from the histogram, or by `upper_bound` steps). Cut each run into pieces of at most 16 K rows. Worker threads binary-search each piece in parallel, then scan only the matching rows, with no per-row filter.
   - Otherwise, use the EventDate zone maps: skip a zone, take all of it, or filter it row by row.
5. The scan hands out morsels through an atomic counter. It sums the codes of the two numeric columns, adding `base·count` at the end for one encoding or looking values up in the dictionary for the other. It sets one bit per UserID code in a per-thread bitmap, using a loop unrolled 4 ways. After a spin barrier, each thread ORs and popcounts its share of the bitmaps. All bitmaps come from one zero-filled anonymous `mmap`. If the code space is too large for bitmaps, codes are hash-partitioned to threads and counted with sort and unique.
6. Threads used = `min(num_threads, round(matched_rows / 250 K))`, at least 1.
7. Output: the sum as a 128-bit integer, the average as `%.17g` of `(double)sum / count`.

**Facts and checks:** as listed in the summary above. Nothing is hard-coded from the development data; column widths are dispatched at run time with `visit_codes`.

**Verification:** `check.py` returned EXACT for 20 sets:
- the default range
- single days, and days with no data
- `$1 > $2`
- ranges before, after and spanning the data
- 1970 to 9999
- a leap day

Test builds with compile-time `-DTEST_*` hooks (off in `build.sh`) forced each fallback: no sort fact, no histogram, the hash-partition distinct count, and CounterID runs without a histogram. All were byte-identical at 1, 3, 5 and 32 threads.

**Timings:** see the table above. In-process costs per row of 1.1 M rows:
- the UserID bitmap: about 0.33 ns
- the two sums: about 0.06 ns
- first-touch page faults on the mapped columns: about 18 µs per MB

**What did not help:**
- `MADV_POPULATE_READ` on the column ranges was about 90 µs slower than faulting pages on demand.
- A byte array instead of bits: the zeroing and the larger merge cancelled the faster loop.
- 20 or more threads for under 1 M rows: thread start-up and scheduling delays on the shared machine cost more than they saved.
- Dynamic linking added about 0.12 ms per process compared with static linking.

**CATALOG.md gaps:**
- No run or offset table for CounterID or (CounterID, EventDate), so date ranges need binary searches.
- Run boundaries rely on the CounterID histogram, which exists only when there are at most 65,536 codes.
- It does not say whether `sort_key` can be missing.
- The text format of the `sum` fact is implicit; `fact_i128` reads it fine.
- Open plus parsing 5 columns takes about 20 µs per process, not 9 µs.

Files are in /path/to/AgentDB/ProbeExp/b4_hits/q_agents/h1/:
- h1.cpp
- build.sh
- h1
- timeline.log
