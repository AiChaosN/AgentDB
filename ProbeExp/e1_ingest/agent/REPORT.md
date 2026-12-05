# REPORT — E1 storage manager

(Written by the E1 agent; the harness did not let the sub-agent create this file, so it was saved verbatim from the
agent's final message by the coordinator on 2026-11-19.)

## Design and why
Read-only column store for compiled multi-threaded scans: one flat, uncompressed, mmap-able file per column,
text catalog with encodings/statistics/verified facts, header-only reader `store.h`. Priorities in judging order.
- Types: ints, decimals (exact hundredths) and dates (days since 1970) are signed ints of the narrowest width
  that holds the verified [min,max] (SF1: dates 2 B, quantity 2 B, discount/tax 1 B, keys 2-4 B). CHAR(1) = raw
  byte. Low-cardinality strings (<=65535 distinct and <= rows/2) -> dictionaries sorted by bytes (code order =
  string order; LIKE/IN evaluated once per entry). Equal-length strings stored without offsets; rest offsets+bytes.
- Created row order: dimension tables by PK (verified pk_dense => row = key - base); orders by
  (o_orderdate, o_orderkey); lineitem grouped by order in exactly the orders row order (CSR orders.li_offsets);
  partsupp grouped by part (CSR part.ps_offsets). Date predicates are the dominant filters on this schema:
  clustering by order date makes orders date ranges exact row ranges and gives lineitem's three date columns
  tight zone maps (1-year l_shipdate range -> 20% of blocks, 1 month -> 6.5%) while keeping lineitem
  co-clustered with orders for order-at-a-time work (EXISTS, group by orderkey).
- Every FK resolved at load to an int32 row-id column (incl. composite lineitem->partsupp): joins are array lookups.
- Facts (verified, readable through store.h): column min/max/ndv/sorted/strict/length range/zone maps;
  table order, pk_unique, pk_dense/base, fk_valid per FK, CSR validity, clustered_by_order, and date-spread facts
  (l_shipdate - o_orderdate in [1,121] etc.) that push lineitem date filters down to an orders row range.
- Lossless and deterministic: content independent of input order and thread count (shuffled SF1 -> byte-identical
  store; 1 vs 32 threads identical). Non-canonical numeric spellings allowed by DATA.md (007, -0, -00.50) are kept
  in a per-table exceptions file used only by dump.

## Load pipeline
mmap input -> parallel chunking (AVX-512 newline count) -> parallel typed parse (AVX2 delimiter search, canonical
check) -> counting-sort permutations (date buckets / order-row buckets / part-row buckets; direct placement for
dense PKs; comparison sort only as fallback) -> one gather pass per column (narrowing + zone maps + sortedness)
-> dictionary detection with per-thread hash sets -> parallel file writes. Persistent pool of num_threads threads.

## Measurements (SF1, warm cache, noisy shared machine, min of runs)
- load 32 threads: 0.55 s; 1 thread: 2.56 s
- store size: 729 MB (du -sb) vs 1,110 MB raw; comments ~55% of it, row-id columns ~17%
- peak RSS: 1.5 GB at SF1, 6.2 GB at 4x (load 2.3 s) -> ~15.5 GB expected at 10x
- round trip OK: SF1, shuffled SF1, 4x (SF1 copies with offset keys), edge-case set
- examples/q6.cpp (TPC-H Q6, 32 threads, zone-map skipping): 123141078.2283 in ~1 ms

## What did not help / not done
- Spawning threads per parallel step (~200 steps) cost ~0.05 s -> persistent pool.
- Full dictionary detection on unique columns filled large hash sets before giving up -> deterministic
  65536-row sample pre-check (0.60 -> 0.55 s); affects only the encoding choice.
- No compression: comments are ~400 MB of 729 MB; a word/FSST codec would ~halve the store but slow LIKE scans
  and loading; size is the last criterion.
- Kept row-id columns even where pk_dense makes them redundant (~60 MB at SF1) for one uniform join path.
- Sorting lineitem by l_shipdate would prune shipdate better but break co-clustering with orders.
