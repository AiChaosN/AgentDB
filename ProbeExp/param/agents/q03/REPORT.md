<!-- Written by the P1 param q03 agent; the harness did not let the sub-agent create this file, so the coordinator saved it verbatim from the agent's final message. -->

**Plan**
1. **Segment:** look up `$1` in the `c_mktsegment` dictionary. If it is absent, print the empty result. Otherwise the test is `codes[o_custkey_row[r]] == code`; no customer bitmap is built.
2. **Order range:** `o_orderdate` is sorted, so a binary search finds the end row for `< $2`. The spread fact (`lo,hi`) gives two more bounds:
   - the start row: no qualifying lineitem can belong to an order with `o_orderdate < $3+1-hi`;
   - a split point: in orders with `o_orderdate >= $3+1-lo`, every lineitem qualifies, so `l_shipdate` is not read there.
3. **Join and group:** one group per order, with no hashing. The lineitems of an order are its range in `li_offsets`.
4. **Kernel:** AVX-512, in blocks of 2048 orders.
   - Pass 1 builds a prefix sum over the block's lineitems, 8 at a time: `ep*(100-disc)`, masked by `shipdate > $3`.
   - Pass 2 handles 8 orders at a time. It reads the customer's segment byte with an aligned 8-byte gather, takes each order's revenue as the difference of two prefix-sum values, and compares it with the current top-10 threshold. The only branch is the rare "candidate" case, which does a scalar top-10 insert.
5. **Merge:** each thread keeps its own top 10, ordered by revenue descending, then `o_orderdate`, then `o_orderkey`. Revenue is exact int64 in 1/10000 units and printed with 4 decimals.

**Optimisations, in order of effect**
- **AVX-512 kernel:** 2x faster than the per-order loop (0.17 ms vs 0.36 ms warm, default range, 1 thread). A scalar branch-free version was slower until I removed a branch GCC had generated on `l_shipdate > X`; it mispredicted about 50% of the time near the date bound.
- **Static linking plus filtered store open:** `store_lazy.h` maps only the 9 columns needed, parses with `string_view`, and opens files relative to one directory handle. Together with `-static`, the empty-result run fell from 1.18 ms to 0.19 ms.
- **Thread start-up:**
  - Stacks are allocated in one block up front, and threads start each other in a 4-ary tree.
  - Threads are detached and only start children while work is left.
  - The main thread waits on a "done" counter, not on thread exit, then exits immediately. It never leaves the scope that owns the shared state, so late threads never touch freed memory.
  - Plain `std::thread` cost about 0.6 ms for 31 threads, because each stack allocation contended with the workers' page faults.
- **Morsels and thread count:**
  - Each thread gets 4 large contiguous chunks, so threads fault in different pages.
  - Threads = min(num_threads, cores/2, lineitems/65536). The full scan is limited by memory bandwidth and page faults (about 55–90 GB/s); on this shared machine 16 threads always beat 32.

**Store facts relied on, and how each is checked:** as listed in the summary above. Every fallback was checked against the oracle using test-only compile flags (`-DFORCE_NOSPREAD`, `NOCSR`, `UNSORTED`, `GENERIC`, `NOPOS`, `NOAVX`, and a combination); all were EXACT.

**Timings:** as in the table above.

**What did not help**
- `adb::prefault` (`MADV_POPULATE_READ`) per chunk: 1.5–2x slower at 32 threads, and no different on 1 thread.
- `MADV_HUGEPAGE`: the page cache is not mapped with huge pages here, so it had no effect.
- 32 threads instead of 16, small interleaved chunks, and minimum work per thread anywhere from 32K to 128K lineitems: no gain, or worse.

**CATALOG.md: missing, unclear or wrong**
- **Store open cost:** opening the store is 0.1–0.2 ms, a large share of a small query; a lazy or column-filtered constructor belongs in `store.h`. The "< 1 ms" claim is true but misleading. `-static` is worth recommending.
- **Prefault advice:** the §5 suggestion is counter-productive at 32 threads. Demand faults over large chunks, one per thread, were best.
- **Tail slack:** nothing says whether column files are padded or how far past the end reads are safe. I used only aligned 8-byte reads inside the page of a valid byte, which is always safe.
- **Fact implications:** it is not stated that `spread.*` and `li_offsets=1` imply `fk_valid.l_orderkey=1`. I check them separately.
- **Sign of revenue terms:** that every revenue term is positive has to be worked out from column min/max. It is worth giving as an idiom.
- **Result scale:** the DuckDB result type for the sum, DECIMAL(38,4), and its 4-decimal printed form are not mentioned.
