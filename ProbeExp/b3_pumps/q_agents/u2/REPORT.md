<!-- Written by the B3 u2 agent; the harness did not let the sub-agent create this file, so the coordinator saved it verbatim from the agent's final message. -->

# u2: report

The query returns the top 20 old `HX-%` pumps (installed before 2016) that have a `REPAIR` service costing more than 2000.00, ranked by how many of their readings have pressure above 420.00. Files: `u2.cpp`, `build.sh` (static g++ build; it includes the published `store.h` for its column/table types, `visit` and formatting helpers).

## Plan
Each pump id `v` is mapped to a key `v - kmin`. `[kmin, kmax]` is the union of the exact min/max of `p_id`, `r_pump` and `v_pump`, so every lookup from any of the three columns is in bounds. This means the plan doesn't depend on foreign-key containment or on `p_id` being dense.

1. **Pump phase** (chunks of 4096 rows):
   - Keeps pumps installed before 2016-01-01 whose model starts with `HX-`.
   - The `LIKE 'HX-%'` test runs once per dictionary entry, not per row.
   - Matches go into the `cand` bitmap, with one atomic OR per 64-bit word.
2. **Service phase** (chunks of 8192 rows, AVX-512):
   - Keeps rows where `v_kind` is `REPAIR` and `v_cost` is above 2000.00.
   - The pump keys of passing rows are compressed (`vpcompressd`) into a small buffer and looked up in `cand`.
   - Hits are atomically OR-ed into `qual`, which holds the qualifying pumps (candidates that also pass the IN subquery).
3. **Rank directory:** each thread builds its own popcount prefix over `qual` (782 words on s1). This gives each qualifying pump a dense group number without another synchronisation point.
4. **Reading phase** (chunks of 16384 rows, AVX-512):
   - Compares 32 pressures at a time against the threshold.
   - Compresses the pump keys of passing rows (~23% of rows) into a 2048-entry buffer.
   - Looks them up in `qual`, collecting hits without branches.
   - Hits (~0.8% of rows) increment a per-thread counter for that group.
5. **Final step** (main thread):
   - Sums the per-thread counters.
   - Maps group numbers back to pump ids by walking the set bits of `qual`.
   - Sorts by count descending then `p_id`, keeping the top 20 (`partial_sort`).
   - Looks up `p_model` from the pump row: `id - base` when `p_id` is dense, otherwise one scan of `p_id`.

**Process-level optimisations**
- **Static binary:** saves ~0.4 ms of dynamic loading.
- **Minimal `meta.txt` parser:**
  - Maps only the files of the 8 columns the query reads; the tiny dictionary files are read with `read()` instead of mapped.
  - `Store::open` maps all ~70 files and cost ~0.35 ms on s1.
- **Thread pool:**
  - Spawned as a binary tree on the first line of `main`, so it overlaps with opening the store.
  - All thread stacks come from one pre-made mapping, so creating a thread does no mmap of its own.
- **Chunk-completion counters instead of barriers:** a phase starts when all chunks of the previous phase are done, so a late-starting thread never delays anyone.
- **Thread cap:** at most min(T, 10) threads. Every phase is memory-bandwidth bound, and 8–12 workers measured faster than 32 on both s1 and s10.
- **General paths:**
  - If the key range is larger than max(2^24, 32 × pump rows), sorted candidate ids plus an open-addressing hash table are used.
  - Any encoding or width other than the vectorised ones uses scalar kernels templated over `visit`. The vectorised ones are For with 2- or 4-byte `r_pump`/`v_pump`, 2-byte `r_pressure`, 2- or 4-byte `v_cost`, and 1-byte dictionary `v_kind`.
  - Plain-string `p_model`/`v_kind` are compared byte by byte.

## Store facts relied on, and how they are checked

| fact | used for | check |
|---|---|---|
| `enc`, `width`, `base`, `off_width`, `dict_size` | choosing the code path; thresholds in the stored domain | Read per store. Unknown encoding or width exits with code 3 (`ASSUMPTION VIOLATED`). Each data, offset and dictoff file must be at least rows × width bytes (fstat). Dictionary offsets must stay inside `.dictstr`. |
| exact min/max of `p_id`, `r_pump`, `v_pump` | key range (union) and bitmap size | Read per store. A range that is too sparse switches to the general hash path. |
| exact min/max of `v_cost`, `r_pressure`, `p_installed` | clamping thresholds into `[0, max - base]` so they fit the stored width; stopping early on an empty result | Read per store. |
| sorted, duplicate-free dictionary (`find_code`) | finding the `REPAIR` code (−1 means an empty result) | Nothing beyond `store.h`. |
| `dense` flag of `p_id` | `row = id - base`, only for the 20 output rows | Read per store; otherwise one scan of `p_id`. |
| format line `agentdb-pumps 1` | file layout | Checked if present; any other format exits with code 3. |

The plan uses no sort order, uniqueness or clustering fact. From the data contract it uses only:
- **Primary keys are unique:** ids are treated as a set either way.
- **Keys are positive:** the hash path uses 0 as its empty marker; checked through `min > 0`.

Spelling exceptions are ignored, as CATALOG §4.6 requires.

**Validation**
- EXACT on agent_s1, agent_s1_shuf and agent_s10 at T = 1, 2, 3, 5, 7 and 32.
- EXACT on a scratch-pad copy of the dev store re-encoded as follows: pump rows reversed, so `p_id` is a 4-byte For column that is neither dense nor sorted; `p_model` and `v_kind` stored as plain strings; `r_pressure` stored as 4-byte For with base = min.
- The forced general path (`U2_FORCE_GENERAL=1`) and the forced scalar kernels (`U2_FORCE_SCALAR=1`) are EXACT on every store.

## Timings
Minimum wall time of the whole process, from spawn to exit, warm cache, on a shared and noisy machine.

| version | s1 T=1 | s1 T=32 | s10 T=1 | s10 T=32 |
|---|---|---|---|---|
| v1: store.h, threads created per phase, scalar | 6.9 ms | 2.8 ms | 61 ms | 9.5 ms |
| v2: static, lean open, tree pool, gather kernel | 2.4 | 0.90 | 23.6 | 7.8 |
| v3: compress kernel | 1.06 | 0.65 | 13.2 | 8.4 |
| **final**: + vectorised service phase, 10-thread cap, shared stacks, no barriers | **0.88–0.91** | **0.39** | **13.2–16** | **6.95–7.0** |

- **s1_shuf:** same as s1 (0.94 / 0.42 ms).
- **s10 floor:** plain 64-byte streaming of `r_pump` + `r_pressure` (343 MB) reaches ~56 GB/s, about 6.3 ms. Adding the 27 MB service scan, the 32-thread s10 run is at that bandwidth limit.
- **s1 breakdown:** about 0.15 ms is process start, opening the store and starting threads; about 0.2 ms is the scan.

## What did not help
- **`MAP_POPULATE`:** cheap here (the page cache is mapped in 2 MB pieces: 83 µs for 228 MB). But populating serially in the main thread made opening the store slower (0.43–0.73 ms against 0.19–0.30 ms), with no net gain.
- **AVX-512 gather lookup in the bitmap:** 19.5 ms single-threaded on s10, against 9.2 ms for compress plus scalar lookup. Unmasked gathers were worse still.
- **Other variants with no gain:**
  - a byte array instead of the bitmap
  - 256-, 1024- or 4096-entry compress buffers
  - spawning threads after the files are mapped
- **32 threads:** slower than 8–12.

## CATALOG.md: missing, unclear or wrong
- **§7 fault guidance:** it says pages fault in "~64 KB at a time". Here 360 MB took only ~1,000 faults (large folios), so faulting is not the cost; DRAM bandwidth is. The advice to scan with all threads is wrong for this machine, where about 10 threads saturate it.
- **`Store::open` cost:** it maps every file of every column and parses with iostreams, about 0.3 ms. That is comparable to a whole dev-store query, and a lazy or selective open in `store.h` would help every query. The catalog doesn't mention this.
- **Format line:** the `format agentdb-pumps 1` line in meta.txt is not described in §2, and `store.h` ignores it.
- **File sizes:** the catalog doesn't say whether data files are exactly rows × width bytes. I check "at least that size" with fstat, so a truncated store cannot cause a SIGBUS.
- **Foreign-key ranges:** the catalog doesn't say that FK containment holds for the recorded min/max (the `r_pump` range inside the `p_id` range). I avoid needing it by using the union of the ranges.
