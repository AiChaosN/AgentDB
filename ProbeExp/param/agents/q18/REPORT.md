<!-- Written by the P1 param q18 agent; the harness did not let the sub-agent create this file, so the coordinator saved it verbatim from the agent's final message. -->

Files: `q18.cpp`; `store_lazy.h` (a copy of the published `store.h` with a lazy per-column open added); `build.sh` (`g++ -O3 -march=native -std=c++17 -pthread -static`). Usage: `./q18 <store> <threads> <threshold>`.

## Plan
The IN-subquery and the outer GROUP BY both sum exactly the lineitems of one order: `o_orderkey` is unique and each order has one customer. So the answer is every order with at least one lineitem and `sum(l_quantity) > T`. It takes the top 100 by `(o_totalprice DESC, o_orderdate, o_orderkey)` and joins customer for `c_name` and `c_custkey`.

- **Parameter:** `$1` is parsed the way DuckDB's `CAST(varchar AS DECIMAL(15,2))` does it: whitespace, sign, exponent, and rounding half away from zero (checked against DuckDB). Comparisons are done in hundredths.
- **Fast path (offsets array):** orders are handled 16 at a time with AVX-512, getting each line count `n` from two `li_offsets` loads.
  - An order survives only if `n >= nmin`, the smallest n with `n * max(l_quantity) > T`.
  - Once the top-100 is full, an order also needs a price at least equal to the current 100th price. From then on prices are tested first, and offsets and quantities are mostly not read.
  - Survivors are compressed into a list, so there are no per-lane branches. Each is then summed exactly: one masked 16-byte load plus `madd` for up to 8 lines, a scalar loop otherwise. The result goes into one top-100 shared by all threads under a spinlock; pushes are rare.
  - What gets read depends on T. A threshold of at least (max lines per order × max quantity) reads only `li_offsets`. Low and mid thresholds read mostly `o_totalprice`. T around 300 reads `li_offsets` plus `l_quantity`.
- **Threads:**
  - Count: `nt = min(threads, ceil(sqrt(bytes_to_scan / 400 KB)))`, which gives 8 at SF1 and 24 at SF10.
  - Startup: threads are started as a tree (each starts two more, only while work remains) on preallocated stacks.
  - Work split: each thread owns a contiguous run of 16384-order chunks and takes chunks from the others when it finishes.
- **General path:** used when the offsets array isn't valid. It adds each `l_quantity` into per-order atomic sums and counts through `l_orderkey_row` (rows with -1 are skipped), then does the same top-100 selection.
- **Output and startup:**
  - `c_name` comes through `o_custkey_row`; `c_custkey` is row + `pk_base` when the key is dense.
  - Only the 6–8 needed catalog lines are parsed and only those files are mapped.
  - The binary is static, and it writes once and calls `_exit`.

## Store facts relied on
| fact | use | check / fallback |
|---|---|---|
| `orders.pk_unique=1`, `customer.pk_unique=1` | one group per order, one customer per order | otherwise ASSUMPTION VIOLATED, exit 3 |
| `orders.li_offsets=1`, offsets enc int, width 4, n = orders.rows+1, off[0]=0, off[n]=lineitem.rows | per-order lineitem ranges | otherwise general path |
| `l_quantity` max (and min) | pruning bound; int64 overflow guard (rows × max\|q\| < 2^63) | max ≤ 0 disables pruning; possible overflow exits 3 |
| `o_custkey_row` (width 4, -1 = unresolved) | customer row | checked for each candidate; -1 drops the order |
| `customer.pk_dense=1`, `pk_base`, `pk=c_custkey` | `c_custkey` without reading the column | otherwise read `c_custkey` |
| encodings and widths of quantity, price, date and order key | templates for int8 through int64; SIMD for int16 quantity and int32 price | scalar fallbacks; a non-integer encoding exits 3 |

Nothing about row order, sortedness or clustering is used.

## Verification
All 294 `check.py` runs were EXACT, across SF1, the shuffled SF1 store, SF3 and SF10, both paths, thread counts from 1 to 100, and the edge, spelling and random thresholds listed above.

## Timings
See the table in the summary above (minimum of 20 runs, whole process).

## What did not help
- **Plain per-order scalar loop:** 11 ms at 1 thread, because the 1-to-7-line loops mispredict branches. The vector filter with compression and per-candidate masked loads brought this to about 1.3 ms.
- **Masked loads on unmapped pages:** an AVX-512 masked load with an all-zero mask on a page not yet mapped still costs a slow microcode path; T=350 took 83 ms at 1 thread. Fixed by never loading for pruned orders and keeping each 16-byte load inside one 4 KB page.
- **Prefaulting with `MADV_POPULATE_READ` per chunk:** slightly slower. Normal page faults already map large ranges at once, and filling page tables costs about 20 µs/MB either way.
- **32 threads at SF1:** slower than 8. Each thread costs 6–15 µs to start and join, and threads faulting in the same memory regions contend.
- **One shared chunk counter:** 1.3–1.6x slower at SF10 than giving each thread its own contiguous run.
- **Per-thread top-100 heaps merged at the end:** the merge and sort took about 150 µs, and threads couldn't prune on each other's prices. One shared top-100 cut SF10 T=300 from 3.2 ms to 1.35 ms.
- **Published `Store` constructor:** about 0.6 ms. The lazy version costs about 0.07 ms.

## CATALOG.md gaps
- The constructor eagerly does about 150 mmaps and a full catalog parse, which dominates sub-millisecond queries. A lazy per-column open belongs in `store.h`.
- It doesn't say what `li_offsets` holds when the fact `li_offsets=0`, for example where lineitems without an order go.
- min/max are called exact facts, but `store.h` defaults them to 0 when absent. The catalog should say they are always present for integer columns.
- The §5 `prefault` advice did not help here, and thread start-up cost, which decides the best thread count at SF1, is not mentioned.
