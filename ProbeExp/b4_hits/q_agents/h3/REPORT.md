<!-- Written by the B4 h3 agent; the harness did not let the sub-agent create this file, so the coordinator saved it verbatim from the agent's final message. -->

## Plan
All work is on dictionary codes. Strings are decoded only for the URL entries that can matter and for the 10 output rows.

1. **Rows.** Rows are processed in chunks of 16384, handed out dynamically to threads.
   - `SearchPhrase <> ''` becomes `sp_code >= sp_lo`.
   - Matching rows are written out as (SearchPhrase, URL) code pairs using AVX-512 instructions.
   - Each of their URL codes is marked as "needed": 147 K rows and 83 K distinct URLs on dev.
2. **URL dictionary.** Only dictionary blocks that hold a needed code are decoded, and only up to their last needed entry: 20 K of 36.7 K blocks, 10 MB of 33 MB.
   - My own Huffman decoder looks up 12 bits at a time and gets up to 3 bytes per lookup. It decodes 3 blocks interleaved, which reaches about 2 GB/s per thread (store.h's decoder: 0.35 GB/s).
   - The substring test runs only on needed entries and uses AVX-512 (first-byte and last-byte filter, then `memcmp`).
   - Each entry shares a prefix with the previous one, so only the new part of a string is scanned, plus m-1 bytes of overlap.
3. **Grouping.** Matching pairs are split into partitions by SearchPhrase code and counted. Each partition computes the count and the minimum URL code per SearchPhrase in flat arrays, and keeps its own top 10. The main thread merges the top-10 lists and decodes 20 strings.
4. **Shortcut.** If a byte of the needle has no Huffman code in the URL dictionary, no URL can contain it, and the result is empty.

**Parallel structure.** Phases are separated by counters of completed work, not by thread barriers. Threads are started through a spawn tree. Waiting threads spin for about 0.5 ms and then sleep on a futex. Each thread first maps its own contiguous slice of the URL dictionary.

**Thread count.** The program uses `min(arg, work/550 µs)` threads, where work is estimated as 1 ns per row plus 0.4 ns per compressed dictionary byte.

## Optimisation history (`google`)

| version | 32 threads | 1 thread |
|---|---|---|
| v1: store.h decoder + `memmem` on needed blocks, `std::thread`, spin barriers | 3.9 ms | 18 ms |
| + fast decoder, search only needed entries | – | 9.8 ms |
| + static linking (saves 0.4 ms of dynamic loading) | – | – |
| + futex-backed waits | 2.5 ms | – |
| + no zero-filled per-thread buffers | 2.0 ms | – |
| + completion counters, per-thread prefault (dictionary phase 1.15 → 0.55 ms) | 1.9 ms | – |
| + about 18 threads instead of 32 | 1.3 ms | – |

Single-thread breakdown: row scan 0.8 ms, dictionary phase 8.5 ms (Huffman decoding about 5.2 ms), the rest 0.1–1 ms depending on how many rows match.

## What did not help
- 4 or 6 interleaved decode streams: no gain, because of register spills.
- Pure spinning while waiting: with other load on the machine, runs took 17–50 ms.
- Yielding with `sched_yield` after a short spin: woken threads came back about 0.25 ms late.
- All 32 threads on the dev store: 1.9 ms against 1.3 ms.
- Prefaulting the dictionary on one thread before starting the others: costs as much as it saves.

## Store facts and checks
Same list as in the summary above. Not used: sortedness, zone maps, histograms, or any value from the dev data.

## CATALOG.md gaps
- Degenerate Huffman codes (0 or 1 coded byte) are not described, and it is not stated that every byte that occurs has a nonzero code length. store.h decodes unassigned bit patterns as byte 0 using 0 bits.
- §4 recommends `materialize` (decoding everything) for `LIKE '%x%'`. Decoding only the blocks reachable from the rows that pass the other filter saved about two thirds of the work.
- The stated decode speed undersells what a better decoder can do (2 GB/s against 0.4–0.6 GB/s).
- "Faults are negligible" does not hold for dictionary data read by 32 threads in small interleaved work units (about 0.5 ms); per-thread prefault slices fix it.
- Thread start-up cost is not mentioned, although it dominates at the dev data size.
- No per-block byte or bigram bitmaps and no bit offsets of entries inside a block, so a substring search cannot skip blocks or decode part of one.
