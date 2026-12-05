<!-- Written by the B3 u3 agent; the harness did not let the sub-agent create this file, so the coordinator saved it verbatim from the agent's final message. -->

**Verdict on the dev store:** `EXACT` at 1, 3 and 32 threads.

## Plan
1. **Open only the needed columns.** My own `meta.txt` parser fills `agentdb::Column`, so the `visit`/`str`/`get`/`find_code` helpers from store.h are reused. It maps only the value files of the 11 columns used, plus the `r_power` and `v_day` zone maps: 12 mmaps instead of about 75 (`Store::open` takes ≈0.3 ms).
2. **Sites.** Each site with `s_soil IN ('C','P')` gets a compact group id. Sites that don't qualify go to 8 rotating dummy slots, so the hot loops have no branches.
3. **Pump key → group.** With `p_id` and `s_id` both dense: `site_grp[p_site[key - p_base] - s_base]`. Otherwise an array over the `p_id` range, or a hash map if that range is too sparse.
4. **One parallel phase** over 64 K-row chunks, handed out by an atomic counter:
   - **service:** `v_day` zone maps skip a block or mark it all-qualifying. Pass 1 builds a selection vector with AVX-512 compare + compress. Pass 2 adds count and `sum(v_cost)` without branches, with load widths resolved once per chunk.
   - **reading:** a 64-row AVX-512 mask of `r_state=='R' & r_power==0`, with the constants translated into the stored domain. `r_pump` is read only for the hits (0.4 % of rows). `r_power` zone maps skip blocks that can't contain 0.
   - **merge:** per-thread arrays in lazily zeroed anonymous memory, then a spin barrier, then a parallel merge where each thread handles a slice of the groups.
5. **Inner joins.** Keep groups with both counts > 0, `partial_sort` the top 25, print. Cost is printed as an exact decimal (int128 formatting).
6. **Process-level costs (these dominate at dev scale):**
   - a static binary saves 0.35 ms of dynamic loading;
   - threads are spawned as a tree right after `meta.txt` is parsed, on stacks from one mmap, while the remaining files are mapped;
   - team size = min(T, nproc/2, ⌈bytes scanned / 3 MB⌉), so 7 threads on dev and 16 on 10×;
   - when `r_state`+`r_power` exceed 64 MB, they are read with `pread` into per-thread buffers instead of being page-faulted;
   - the program ends with `_exit`.

## Store facts and how each is checked
- **`format agentdb-pumps 1`:** checked when the line is present, otherwise exit 3.
- **Key density:** `p_id.dense && s_id.dense` (`Seq`) selects the two-lookup path; otherwise array or hash.
- **FK containment:**
  - Dense path: checked from min/max. `r_pump`/`v_pump` must be within the `p_id` range and `p_site` within the `s_id` range, otherwise exit 3.
  - Generic paths: every lookup checks that the key exists, otherwise exit 3.
- **Encodings and widths:** dispatched per column. File sizes are checked against rows × width, otherwise exit 3.
- **`r_state`:** byte encoding compares `'R'`; dictionary encoding uses `find_code("R")`, and a missing code means an empty result. Any other encoding exits 3.
- **`r_power` min/max:** if 0 is out of range, the result is empty. Per-block zone maps skip blocks.
- **`v_day` min/max and zone maps:** skip or all-qualifying blocks.
- **`v_cost` min/max × service rows:** chooses int64 or int128 sums.
- **Block geometry:** `block_rows > 0` and `nblocks·block_rows ≥ rows`, otherwise exit 3.
- **Not relied on:** any sortedness or row order, the `.cnt` files, ndv, or spelling exceptions (ignored, as §4.6 says).

**Test stores (scratchpad only, all matched the transformed oracle output exactly):**
- 10× shuffled with dense keys.
- 10× shuffled with sparse keys (`s_id·5`, `p_id·3+7`, width-4 foreign keys); this exercises the array and hash resolvers.
- Dev data with other encodings: `r_power` width 8, `r_state` as a 2-byte dictionary, `s_soil` as a dictionary, non-zero bases, `p_site` width 4.
- The int128 path, forced once.

## Timings
Whole-process wall time, warm cache, minimum of 9–31 runs. The machine is shared and noisy (load ≈6).

| store | 32 threads | 1 thread |
|---|---|---|
| dev (6 M readings) | 0.42 ms (median 0.48) | 1.22 ms (median 1.26) |
| synthetic 10× shuffled (60 M) | 4.2–4.7 ms | 20–27 ms |

An empty static process takes 0.12 ms.

| version (dev) | 32 threads | 1 thread |
|---|---|---|
| v1: store.h, `std::thread`, dynamic link | 1.63 ms | 2.97 ms |
| + static, own open, tree spawn, adaptive team | 0.76 ms | 2.19 ms |
| + branch-free service | 0.56 ms | 1.32 ms |
| + preallocated stacks, spawn before mmaps | ≈0.47 ms | — |
| + typed service loop | 0.42 ms | 1.22 ms |

## What did not help
- `MAP_POPULATE`, `MADV_POPULATE_READ` per chunk, `MADV_HUGEPAGE`.
- `openat` with a directory handle.
- Chunk sizes from 8 K to 64 K rows (no difference).
- Typed `r_pump` access for reading hits (neutral; kept).
- `pread` on dev: worse at both 1 and 32 threads, because the data stays in the 96 MB L3.
- `pread` at 32 threads on 10×: 5.4 ms vs 4.6 ms with mmap.
- `pread` of `r_pump`: more memory traffic than faulting its pages.
- More than 16 threads on 10×: the scan is bandwidth-bound and gets slower.

## Gaps in CATALOG.md
- There is no selective or lazy open, and the ≈0.3 ms cost of `Store::open` isn't mentioned. That is most of a sub-millisecond query.
- §7 has no caveat on mmap: past L3 size, page-fault cost dominates and `pread` into a small buffer is about 25 % faster at 1–16 threads. Thread-creation cost (≈10–20 µs each) and the benefit of using fewer threads than allowed are not mentioned.
- Not stated:
  - whether `CHAR(1)` columns are always stored as raw bytes;
  - whether the `format` line should be validated;
  - that `nblocks`/`block_rows` consistency and `.zmap` presence are verified facts.
- §3's "SUM of 60 M values ≤ 10^10 cents fits" is ambiguous; the real bound is rows × max|v| < 2^63, which I check.
- There is no per-store fact for foreign-key validity. With dense parents, min/max containment is enough; otherwise every lookup has to check.
