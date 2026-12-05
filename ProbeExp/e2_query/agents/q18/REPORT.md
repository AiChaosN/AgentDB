# REPORT — E2 q18

(Written by the q18 agent; the harness did not let the sub-agent create this file, so it was saved from the agent's
final message by the coordinator on 2026-11-19.)

## Plan
1. Open only the needed columns: `store_q18.h` = copy of `store.h` with an optional column list; only the 9 needed
   column files are mapped, zone maps and exceptions skipped, catalog read with one fread. Open 0.6 ms -> 0.15 ms.
2. Per-order `HAVING sum(l_quantity) > 300` through `orders.li_offsets`, no hashing.
   - Skip small orders: an order with cnt lines has sum <= cnt * max(l_quantity); orders with
     cnt < 30000/max + 1 (hundredths) are skipped without reading quantities (max = 50 keeps orders with >= 7 lines).
   - AVX-512 kernel for 2-byte quantities: phase 1 derives 16 line counts from two unaligned offset loads and
     compresses candidates branch-free; phase 2 sums each candidate with one masked load (128/256-bit, scalar > 16).
     Other widths: templated scalar loop. Work handed out in 16384-order chunks via an atomic counter.
3. Final join and sort: outer sum = subquery sum (o_orderkey unique); customer via `o_custkey_row`; price, date and key
   gathered only for qualifying orders; partial_sort by price desc, date asc, key; keep 100.
4. General path without the offsets facts: per-order-row int64 sums via `l_orderkey_row` with atomic adds, -1 skipped.
5. Process overhead: `-static`, exit via fflush + _exit(0); threads = min(num_threads, chunks, sqrt(orders/50000))
   (5 on SF1, ~17 on SF10).

## Store facts relied on
| fact | use | check / fallback |
|---|---|---|
| orders.pk_unique=1, customer.pk_unique=1 | group by order = group by l_orderkey; one customer per order | else ASSUMPTION VIOLATED, exit 3 |
| orders.li_offsets=1, lineitem.clustered_by_order=1 | per-order fast path | also li_offsets int32, n = orders+1, off[0]==0, off[n]==lineitem rows; else general path |
| l_quantity max | skipping small orders | only if recorded; none skipped if absent; nothing qualifies if max <= 0 |
| l_quantity integer-encoded | kernels | else exit 3; widths 1/2/4/8 handled |
| rowid -1 when unresolved | inner join | -1 rows dropped |

## Verification
SF1 store EXACT at 1, 3, 32 threads. Modified store copies (li_offsets=0, l_quantity as int32/int64, max removed) EXACT
at 1 and 32 threads. Synthetic stores vs brute force at 1/2/7/32 threads, both paths: 0-25 lines per order, negative
quantities, tied prices, 30k and 400k orders.

## Timings (SF1, whole process, min of 20-40 runs, load 11-22, ~0.25 ms harness overhead included)
| version | 32 threads | 1 thread |
|---|---|---|
| v1 stock store.h, scalar, dynamic link | 1.90 ms | 3.47 ms |
| v2 + AVX-512, column-filtered open, static, _exit | 0.86 ms | 0.79 ms |
| v3 final + thread-count rule | 0.53 ms | 0.93 ms |
1 thread: open ~0.15 ms, scan ~0.48 ms (~18 MB), sort+print ~0.04 ms.

## What did not help
Prefaulting chunks (MADV_POPULATE_READ) was slower; tree-shaped thread start gave nothing; 32 threads on SF1 cost
0.3-0.45 ms just to start, more than the scan.

## CATALOG.md gaps
store.h maps all ~150 files at open and reads the catalog with fgetc; the performance guide omits thread-start cost and
static linking; unclear whether min/max are always recorded for integer columns; relation of li_offsets and
clustered_by_order, and contents of li_offsets when its fact is 0, are undocumented; examples/q6.cpp is referenced but
not available.
