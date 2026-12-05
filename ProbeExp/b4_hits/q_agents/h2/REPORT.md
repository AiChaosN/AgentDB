<!-- Written by the B4 h2 agent; the harness did not let the sub-agent create this file, so the coordinator saved it verbatim from the agent's final message. -->

# h2: top search phrases of one search engine by distinct users

`./h2 <store_dir> <num_threads> <SearchEngineID>`. Build: `./build.sh` (g++ -O3 -march=native -std=c++17 -pthread **-static**).

## Verdict
EXACT on the development store for all 57 SearchEngineID values that occur, plus -32768, 32767, -1, 256, 1000, 5, 7 (values that don't occur). Outputs are byte-identical for 1, 2, 3, 7, 16, 32 and 64 threads. Extra checks against a brute-force reference (std::map/std::set over decoded values):
- both aggregation paths forced on (small/sort path and large/pruning path);
- 64-bit user codes (16-byte pairs) forced on;
- a store without `''`, simulated by including `''` and comparing with the reference that includes it.

The AVX-512 mask helpers were unit-tested against scalar code for 1-, 2-, 4- and 8-byte codes.

## Plan
Everything runs on codes. Only the ≤10 output strings are decoded.
1. `k = SearchEngineID.find_code(v)`. If it is -1, or `hist[k] == 0` when a histogram exists, print nothing (~0.6 ms, mostly process start).
2. **Phase 1 (parallel scan, morsel = one zone of `zone_rows`, atomic counter):**
   - Skip a zone when `k` is outside the SearchEngineID zone range, or when the SearchPhrase zone max is the empty code.
   - Per 64 rows, an AVX-512 `cmpeq` mask on SearchEngineID. When ≥8 bits are set, also AND a vector mask `phrase != ''`.
   - For each set bit, append the pair (phrase code >> lg, user code) to the thread's stream for partition `p & (NB-1)`.
   - Streams are linked lists of 1 KB chunks bump-allocated from a per-thread, 2 MB-aligned region of one `MAP_NORESERVE` arena. No malloc in threads.
3. **Phase 2 (parallel over NB partitions; all pairs of a phrase are in one partition):** compute the exact local top 10 by (users desc, hits desc, code asc).
   - *Small partitions* (n < 2048 or n < m/8): copy, sort (pl, u), group.
   - *Large partitions:*
     1. Count hits per local code in an L2-sized slice (≤32 K phrases; NB is raised to guarantee this).
     2. Take the 10 phrases with most hits and compute their exact distinct users (sort+unique). The minimum is L, a lower bound on the 10th-best users.
     3. Since users ≤ hits, only phrases with hits ≥ L can qualify. hits==1 means users==1. The rest are scattered into segments, then sort+unique.
   - The threshold scans over the counters use AVX-512 compares.
4. Merge the NB local top-10s, decode ≤10 strings, escape `\\`, `\t`, `\n`, and `write`.

**Process-level optimisations.** These matter most here, because the computation is ~0.3-0.5 ms:
- static linking saves ~0.38 ms of libstdc++ loading;
- threads are spawned as a binary tree (thread t starts 2t+1, 2t+2) on stacks pre-allocated in one mmap (`pthread_attr_setstack`), detached and never joined;
- main exits with `_exit` as soon as all partitions are done;
- per-thread / per-partition memory regions are 2 MB aligned, so concurrent page faults hit different page-table locks.

## Store facts relied on, and how they are checked
- **Code order = value order** (FOR/DICT/SDICT contract). Used for the final `ORDER BY SearchPhrase` tie-break on codes.
- **Empty string = code 0 iff it occurs.** Derived from the dictionary itself (decode entry 0). Cross-checked against the `empty_code` fact, with `ASSUMPTION VIOLATED` + exit 3 on mismatch. The no-empty case is handled (`<> ''` is then always true).
- **`hist` of SearchEngineID** (only if `has_hist()`):
  - `hist[k]==0` gives an empty result. This trusts the loader-verified fact.
  - `hist[k]` is also the capacity bound of the pair arena. Overflow is detected, so an undercount can only cause exit 3, never a wrong answer.
- **Zone maps** (store structure, read per store): used only to skip zones. Used only if both columns have zones and equal `zone_rows`.
- **Codes < ncodes:** bounds-checked in the large path (exit 3), and `StrDict::get` throws otherwise. `ncodes(SearchPhrase) ≤ 2^32`, < 2^31 pairs per partition and < 2^32 chunks are checked (exit 3).
- **Widths and encodings** are read at run time. All widths of SearchEngineID/SearchPhrase/UserID are instantiated via `visit_codes`. Nothing from the dev data is hard-coded. No sortedness facts are used.

## Timings (dev store)
Shared, noisy machine. Min of 40 runs, wall clock from bash including fork/exec. `/bin/true` measures ~0.7 ms in the same harness.

| param | 1 thread | 32 threads |
|---|---|---|
| 2 (default, 97 K matching rows) | **1.53 ms** | **1.01 ms** |
| 3 | 1.34 | 0.93 |
| 4 | 1.36 | 0.91 |
| 0 (900 K rows, nearly all `''`) | 0.80 | 0.76 |
| 85 | 0.83 | 0.86 |
| 32767 (absent) | 0.60 | 0.58 |

The first correct version (dynamic linking, `std::thread` + join, `std::vector` buffers) took 2.86 / 2.29 ms on the default. Peak RSS is ~12 MB.

In-process breakdown at 32 threads (default parameter):
- setup ~55 µs (store open + 3 columns);
- phase 1 ~170 µs (~10 MB of codes; close to the DRAM bandwidth this box gives under load);
- phase 2 ~80 µs;
- decode + output ~40 µs.

## What did not help
- **Spawning 31 threads serially from main:** ~0.66 ms. Joining stragglers cost another ~0.6 ms. Fixed by the tree spawn and detached threads.
- **One shared pair arena / shared scratch with atomic bump allocation:** all threads faulted pages inside the same 2 MB regions, giving page-table lock contention (~25 µs per morsel at 32 threads vs ~7 µs at 1). Per-thread 2 MB-aligned regions removed most of it.
- **Prefaulting the code arrays** (`MADV_POPULATE_READ`, or touching one byte per page) in main: costs about what it saves (~0.17 ms).
- **`MADV_POPULATE_WRITE` of the anonymous buffers, and `MADV_HUGEPAGE` on the file mapping:** no measurable gain within the noise.

## CATALOG.md: missing, unclear or wrong
- **Wrong in practice:** "first touch ... minor page fault ... negligible for code arrays". Here, first touch of the 8.8 MB of SearchPhrase + UserID codes costs ~0.3-0.5 ms with one thread, as much as the computation itself. At 32 threads, concurrent faults in the same 2 MB regions serialise on page-table locks.
- **Missing:** process-level costs dominate small queries. Dynamic loading of libstdc++ is ~0.4 ms (static linking avoids it), and thread creation is ~20-40 µs per thread. A note would save every query agent the same discovery.
- **Unclear:** whether `hist` counts are guaranteed exact. They are listed as statistics, and "facts are verified" is said only generally. Also not stated: whether zone maps exist for width-0 columns (store.h requires `zones_off`).
- **Missing:** an explicit bound on `ncodes` per width (e.g. that sdict codes always fit 32 bits). A program must check this itself.
