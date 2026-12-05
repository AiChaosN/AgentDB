# U5 — query compiler report (stage optimize)

## Plan
1. Open the store with a column filter (local copy of `store.h`, extended with an optional `want(table,col)` callback
   in `Store::open`): only r_pump, r_day, r_pressure, r_note, p_id, p_fw are mmapped (open: ~270 µs → ~120 µs).
2. Pump side: fw_major = split_part(p_fw,'.',1) once per p_fw dict entry (per row if Plain) → group id per pump row.
3. Row range `[r_day.lower_bound_row($2), rows)`; contains() evaluated once per r_note dict entry (memmem per row
   if Plain). Empty $1, or a text contained in every entry → no note filter; no entry matches → no scan at all.
4. Scan in 64K-row chunks (dynamic), each processed in 4096-row sub-blocks: match mask → compacted index list
   (stack buffers, L1-resident) → for matching rows: count/sum into 4 interleaved copies of the per-group
   counters (breaks the store-to-load dependency chains with only ~9 groups) + per-thread bitmap of pumps seen.
   Per-thread state lives in one zeroed allocation with cache-line-padded regions (no false sharing).
   COUNT(DISTINCT r_pump) = popcount of the OR of the bitmaps per group (each pump is in exactly one group).
5. Single thread: aggregates per pump row instead (no group lookup in the loop) and folds at the end.
6. Threads: min(num_threads, ceil(rows_in_range / 256K)) — beyond that, thread creation + fault contention cost
   more than they save (measured). With >1 thread the column slices are read by `pread` into per-thread
   buffers instead of touching the mmap (avoids page-fault contention); falls back to the mapping if a file cannot
   be opened or a read is short. With 1 thread the mapping is used (faster there).
7. Static link (-static) saves ~0.4 ms of dynamic loading per process.
8. avg = sum_cents / n / 100.0, printed with the shortest of %.15g/%.16g/%.17g that round-trips.

## Store facts used (read from meta.txt at run time, each printed as a PATH line)
- `p_id.dense` → pump_row = r_pump - p_id.base; general: sorted (key,row) vector + binary search.
- `r_day.sorted` → binary-search the start row; general: scan all rows and filter r_day per row.
- `r_note.enc == Dict` → per-entry match table; general: substring search per Plain row.
- Widths/bases/encodings of every column are dispatched at run time (slice()/visit/visit_codes, Seq included).
General paths were tested by compiling with `-DFORCE_GENERAL` (forces dense/sorted paths off): EXACT.
Nothing assumed beyond DATA_PUMPS.md (FKs resolve, no NULLs).

## Timings (dev store, warm cache, whole process, min of 10; machine shared/noisy)
| params | 32 thr (before → now) | 1 thr (before → now) |
|---|---|---|
| sensor 2025-01-01 | 3.1 → 1.5 ms | 4.2 → 2.8 ms |
| '' 2024-01-01 (all rows) | 5.3 → 1.8 ms | 10.2 → 5.2 ms |
| e 2024-06-01 | 4.5 → 1.7 ms | 15.8 → 4.8 ms |
Process start alone ≈ 0.7 ms.

## Verification
check.py EXACT at 1, 5, 32 threads (normal and FORCE_GENERAL builds) for: (sensor,2025-01-01), ('',2024-01-01),
('é',2024-06-15), ('zzz',2025-01-01), ('e',2030-01-01), ('al',1999-03-03), ('e',2024-06-01), ('s',2025-12-31),
('',2025-12-31), ('.',2024-02-29).

## Documentation gaps
- Rounding of DuckDB's AVG over DECIMAL to DOUBLE isn't documented; sum/count/100.0 matches.
- `Store::open` maps every file of every table; there is no way to open only some columns (added locally).
- §7 suggests 64K-row chunks on all threads; on this machine page-fault contention on the shared mapping makes
  >~8–12 threads slower for a 6M-row scan, and pread scales better — worth documenting.
