<!-- Written by the B4 h4 agent; the harness did not let the sub-agent create this file, so the coordinator saved it verbatim from the agent's final message. -->

# h4: top pages of one counter in a date range

Files: `h4.cpp`, `fastmeta.h` (a lean hits.meta reader), `store.h` (unmodified copy, used for `StrDict`, `Enc`, `days_from_civil`), `build.sh` (static link, `-O3 -march=native`, gc-sections).
Result on the dev store: **EXACT** for the default parameters at 1 and 32 threads. A batch of 159 parameter sets (big, small, absent and extreme CounterIDs; empty, reversed, single-day, outside-the-data and 0001..9999 date ranges; 40 random sets) was run at 1, 3 and 32 threads, for several seeds, with no failures. Test-only builds also pass: forced multi-thread path (`-DROWS_PER_THREAD=1000`), the two fallback paths (`-DH4_TEST_NOSORT=1/2`) and a build without AVX-512. A unit test checks the AVX-512 kernel against the scalar kernel for 16- and 32-bit URL codes.

## Plan
1. Parse the parameters the way DuckDB casts them (32-bit integer; `Y-M-D` date). Turn every predicate into codes once: `find_code(CounterID)`, `[lower_code(d1), upper_code(d2))` for EventDate, `find_code(0)` for DontCountHits and IsRefresh, and `empty_code` for `URL <> ''`. Any impossible predicate means an empty result: the program exits at once.
2. Row range: zone maps narrow the CounterID binary search to one zone at each end, then two binary searches on EventDate inside the counter run. What is left is one contiguous range where only DontCountHits, IsRefresh and URL are tested.
3. Filter: one AVX-512 kernel (two byte compares, URL≠empty, `vpcompressd`) emits the URL codes of qualifying rows. A generic per-width kernel handles all other widths and the fallback paths.
4. Aggregation (GROUP BY URL works on codes; code order is byte order, so the `URL` tie-break is code ascending):
   * **1 thread** (range < 50K rows or `num_threads=1`): 8-bit counters over the whole URL code space in lazily zero-faulted memory. A counter that wraps adds 1 to a 32-bit overflow counter, which is also lazily faulted. Per-page flags limit the harvest to touched pages. The harvest is an AVX-512 `>= threshold` scan against the current 10th best.
   * **Several threads** (T = min(threads, rows/50K)): morsels of 16K rows are handed out by an atomic counter. In pass A each thread counts rows per partition (partition = code >> shift, ≥ 4T partitions of ≤ 16K codes). In pass B it filters the same morsels again and scatters the 16-bit offsets into its own buffer, which is sized exactly. After a barrier, each partition is counted by one thread in a dense u32 array that stays in L2. The harvest is either a SIMD scan of the array or a second pass over the offsets, and it resets the array. A sort is used for very sparse partitions. A top-10 is merged per thread and then globally.
   * Threads are started as a tree (each thread starts half of its remaining range), with stacks from one arena and no malloc inside threads. They are detached, never joined: the main thread waits on a completion counter and calls `_exit`.
5. Output: decode only the ≤ 10 result strings. Each block is decoded only up to the wanted entry. The Huffman table is built only when output exists, and the decoder reads 4 symbols per 8-byte load. Strings are escaped as in DATA_HITS (`\\`, `\t`, `\n`).

Startup: static binary. `fastmeta.h` mmaps hits.meta and finds every `[column X]` header with one SIMD pass, so it avoids store.h's `read()` into a std::string, its per-key std::string allocations and its eager Huffman tables. Store open plus columns take about 12 µs instead of about 35 µs.

## Store facts relied on, and how each is checked
| fact | check / fallback |
|---|---|
| CounterID codes non-decreasing | column fact `sorted=1` read at run time; otherwise full scan with a per-row CounterID filter |
| EventDate non-decreasing inside a CounterID run | table fact `sort_key` must start with `CounterID,EventDate` (and CounterID `sorted=1`); otherwise per-row date filter on the counter range |
| zone maps (min/max code per `zone_rows` rows) | used only to narrow the binary search; documented for every column |
| code→value map strictly increasing; sdict in memcmp order | documented format invariant (used for code-range predicates and tie-break) |
| `empty_code` of URL | column fact read at run time |
| ≥ 64 zero bytes after every array | documented; SIMD tail loads use it and the lanes are masked |
| widths (CounterID, EventDate any width; DCH/IsRefresh ≤ 1 byte; URL 2/4 bytes for the fast kernel) | `width` read per store; other widths take the generic kernel. URL width 8 or ncodes ≥ 2^32 and nrows ≥ 2^32 → `ASSUMPTION VIOLATED`, exit 3 |
| store format | `format=agentdb-hits-1` is checked; missing facts → error exit 1 |

Nothing is derived from the dev data (counts, ranges, encodings).

## Timings (dev store, warm cache, min of 60 runs; the machine was shared, load 2–13)
| params | 1 thread | 32 threads |
|---|---|---|
| default `62 2013-07-01 2013-07-31` (61K rows in range) | **0.24 ms** | **0.23 ms** |
| `3922` full month (largest counter, 541K rows) | 0.61 ms | 0.37 ms |
| `1483 2013-07-03 2013-07-15` | 0.32 ms | 0.32 ms |
| tiny counter `17` | 0.114 ms | 0.116 ms |
| absent counter `63` | 0.105 ms | 0.109 ms |
| (floor: a static `int main(){}` started the same way) | ~0.09–0.10 ms | |

For larger ranges than the dev store has, a test build counted the whole table 4 times (4.4M rows): 3.6 ms with 1 thread, about 0.9 ms with 16 threads and about 1.0 ms with 32 threads.

First version: default parameters took 0.74 ms at 1 and at 32 threads, and 3922 took 2.5 / 0.8 ms.

## What did not help / lessons
* **Page faults dominate.** Fresh anonymous memory costs about 0.6 µs per 4 KB page (MAP_POPULATE about 0.5 µs; a 2 MB THP about 70 µs; the 64 KB mTHP sizes are disabled on this host). The first version used zero-initialised `std::vector`s sized for the range and a 32-bit dense array, and spent most of its time faulting. The fixes were lazily faulted mmap, 8-bit counters, 16-bit partition offsets and exact-size buffers.
* Pre-faulting the multi-thread arena (MADV_POPULATE_WRITE) did not speed up phase 1.
* Thread creation costs about 10–25 µs per thread and is serialised. `join` sometimes cost hundreds of µs. Tree start with preset stacks and detached threads helped. More threads than about rows/50K gave nothing on the dev sizes.
* The single-thread harvest first scanned 4096 counters per page with scalar code and was slower than the counting. A SIMD threshold scan fixed it.
* One pass with a 4-byte per-row code list followed by a scatter was slower than two filter passes with 16-bit offsets, because of memory touched.
* A 2-symbols-per-lookup Huffman table would cost about as much to build as it saves for 10 strings.

## CATALOG.md / store.h gaps
1. `col.find_code(0)` does not compile: the literal 0 matches the `int64_t`, `string_view` and `const char*` overloads. It needs `(int64_t)0`. That is exactly what `= 0` predicates use.
2. The quoted "store + 3 columns opened in about 9 µs" holds only for a warm process. In a fresh process, `Store::open` plus 5 columns took about 35 µs: `read()` into a zero-filled std::string, one std::string per key, a linear `find` of `"\n[column X]\n"` and an eager Huffman table for every VARCHAR column. For queries that run in 100–250 µs this matters; a lazy table and a section index would help.
3. Nothing says that fresh anonymous memory costs about 0.6 µs per 4 KB page. That cost, not the code arrays, dominates GROUP BY structures at these sizes.
4. String dictionary: decoding entry k needs all earlier entries of its 16-entry block, because there are no per-entry bit offsets. At about 2.5 ns/byte plus a page fault per block, printing 10 long URLs costs 15–30 µs.
5. It is not stated whether `sort_key` can be absent or different on other stores, or how "unsorted" is spelled. The program treats absent or different as unsorted.
6. Parameter cast semantics (DuckDB `CAST(varchar AS INTEGER/DATE)`: whitespace, `+`, 1-digit month/day) are not specified. The program accepts those forms and rejects anything else with exit 2.
