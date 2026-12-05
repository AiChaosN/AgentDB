<!-- Written by the B3 u1 agent; the harness did not let the sub-agent create this file, so the coordinator saved it verbatim from the agent's final message. -->

## u1 — monthly energy/flow per region for running pumps

**Verdict:** EXACT on `agent_s1`, `agent_s1_shuf` and `agent_s10`, at T = 1, 2, 3, 5, 7, 12, 32 and 64. Output is byte-identical to the oracle on s1.

### Plan
1. **Lean open.** `meta.txt` is parsed the same way `store.h` does it, but only the 9 needed columns are mmapped (about 12 files; `Store::open` maps about 60). This saves about 0.2 ms. Linking with `-static` saves about 0.35 ms of dynamic-loader time.
2. **Row ranges.** For each month in [2025-03-01, 2025-09-01), `r_day.lower_bound_row` gives a row range. Ranges are cut into 32K-row tasks, each with a fixed month, so `r_day` is never scanned.
3. **Join.** Sites map to region ranks: the dictionary code for Dict, or a sorted unique list for Plain.
   - A u8 lookup table indexed by `r_pump − r_pump.min` gives each pump key's region.
   - Threads build it in parallel over pump-row chunks, followed by a spin barrier.
   - Rows with `r_state <> 'R'`, and foreign keys with no parent, go to a sentinel slot.
4. **Kernel**, used when power and flow are both 16-bit, in 1024-row sub-chunks:
   - An AVX-512 pre-pass gathers the lookup-table byte, selects the sentinel branch-free, adds a 2-way replica offset, and packs one u64 per row as `1<<53 | power<<26 | flow`. The fields cannot carry into each other within 1024 rows.
   - A scalar loop then does one read-modify-write per row.
   - For other widths, a branch-free scalar kernel with 4 replicated accumulator sets runs instead.
   - Sums are kept in the stored domain (u64 per task) and flushed into per-thread i128 totals, adding `base*count`.
5. **Threads.** pthreads with preallocated stacks from one mmap. A new thread is spawned only while scan tasks remain, and the count is capped at 12. Measured on s10 at 32 threads: 1.98 ms with the cap at 12, 2.14 ms at 32.
6. **Output.** Ordered by region rank (memcmp order), then month.
   - `avg` is computed as `(long double)sum / (count*100)`, which matches DuckDB's `AVG(DECIMAL)`.
   - It is printed as the shortest round-trip double via `std::to_chars`.
   - The program ends with `_exit(0)`, skipping the munmap calls.

### Store facts relied on, and how each is checked
| fact | check | if it does not hold |
|---|---|---|
| `r_day.sorted` | meta flag | zone-map block skip, per-row day test and a day→month table |
| `s_id.dense` | meta flag | hash map from `s_id` to row |
| `r_pump` key range ≤ 2^28 | `max − min` from meta | hash map from `p_id` to region |
| lookup table fully written | `p_id.dense` and `p_id` covers `[r_pump.min, r_pump.max]` | memset to sentinel first |
| regions + 1 ≤ 256 | dictionary size or distinct count | u32 lookup table on the generic path |
| `r_pump`/flow/power stored as For with width 2 or 4 | enc and width | generic decode-to-int64 path (any encoding, any width) |
| power and flow width 2 | width | scalar 4-replica kernel |
| `s_region` Dict or Plain, `r_state` CHAR(1)-encoded | enc | `ASSUMPTION VIOLATED`, exit 3 |
| empty result | `r_state.counts['R']`, `r_day` min/max | — |

- **Overflow:** per-task u64 sums are safe for any INTEGER or DECIMAL(10,2) value, and totals are i128.
- **Testing:** every fallback was forced with `-DTEST_{GENERIC,UNSORTED,HASH,NODENSE,LUT32,PLAINREG,NOKERN2}` builds and checked on s1, the shuffled s1 and s10 at 1 and 32 threads; all EXACT.

### Timings (minimum of 20–30 runs, warm cache, shared machine)
| store | T=1 | T=32 |
|---|---|---|
| s1 | 1.20 ms | 0.42 ms |
| s10 | 11.5 ms | 1.87 ms |

- The first correct version took 3.9 / 1.5 ms on s1 and 28.6 / 3.7 ms on s10.
- An empty static process costs about 0.10 ms.
- At 32 threads, s10 has to stream about 135 MB; `r_pump` is 4 bytes wide there.

### What did not help
- **Packing all three aggregates in scalar code** without the vector pre-pass: no faster than three read-modify-writes.
- **Per-group masked AVX-512 accumulation:** about 2x slower, because the accumulators spill to memory.
- **Tree-spawning threads:** no gain over flat spawning with preallocated stacks.
- **More than about 12 threads:** slower on s10 (2.14 ms at cap 32 vs 1.98 ms at cap 12).
- **More than 2 replicas in the two-stage kernel:** slower.

### CATALOG.md gaps
- **Bandwidth:** it doesn't warn that the 10x store is bandwidth-bound at 32 threads, or what the width-4 `r_pump` costs.
- **Encoding guarantees:** it doesn't state that CHAR(1) columns are always CHAR(1)-encoded, or that VARCHAR columns are always Dict or Plain. §4 implies it but doesn't guarantee it.
- **AVG semantics:** it doesn't say how DuckDB computes `AVG(DECIMAL)` or what precision the checker needs. The suggested `sum/count/100.0` in double can differ in the last digit from DuckDB's long-double division.
- **`.cnt` files:** §2 lists `.cnt` for Dict only, while `store.h` also maps it for CHAR(1) columns; that case is only described in §4.5.
- **Page faults:** "~64 KB per fault" understates it. Only about 430 faults were seen for 105 MB, so large folios are in play.
