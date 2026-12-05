# U3 — query compiler report (optimize stage)

## Plan
1. Open the store with a local copy of `store.h` (`./store.h`). It is extended so that only the 11 columns this query
   uses get file mappings, and exception lists are not parsed. Queries ignore them anyway, per CATALOG §4.6.
   This saves about 0.5 ms of open/mmap syscalls.
2. Site mask: `s_soil` byte in {$2,$3}. On the Char1 path, a parameter that is not exactly one byte uses the generic
   `str()` comparison, which matches nothing.
3. Pump→site array `psite[pump_row]` holds the selected site row, or the dummy slot NS.
4. One `parallel_for` over all tasks: the `reading` chunks (32K rows) and the `service` chunks (16K rows).
   This creates the threads only once.
   - reading: AVX-512 builds a 64-row mask from `r_state=='R'` and `r_power == 0-base` (stored domain, every width).
     It then visits only the set bits, which are rare, and looks up `r_pump → psite`. Blocks whose `r_power` zone map
     excludes 0 are skipped. The scan is skipped entirely when 0 is outside [min,max] or `counts['R']==0`.
   - service: a branchless loop. Rows that are not selected go to the dummy slot. Chunks whose `v_day` zone-map max
     is below $1 are skipped.
5. Thread cap: about 1 thread per 3 MB of column data to scan (10 on the dev store, all 32 on a 10× store).
   Spawning idle threads cost more than it saved.
6. Merge the per-thread arrays and apply the inner joins (n_service>0 and n_anom>0). Partial sort, LIMIT 25.
   Exit with `_exit` to skip the munmaps.

## Store facts used (each checked at run time)
- `s_id.dense` gives direct site index; otherwise a hash map. Prints `PATH s_id_dense=`.
- `p_id.dense` gives direct pump index; otherwise a hash map. Prints `PATH p_id_dense=`.
- `r_state.enc == Char1` selects the SIMD byte path; otherwise a generic `str()` path. Prints `PATH r_state_char1=`.
- Column min/max, Char1 `counts`, and the zone maps are used only for pruning. Widths are dispatched with `visit`.
- Nothing is assumed beyond DATA_PUMPS.md. FK integrity is relied on for the direct indexing.

## Timings (dev store, warm cache, minimum of 30 runs, whole process)
- Before this stage: 32 threads about 2.4–2.9 ms, 1 thread about 11–12 ms.
- Now: 32 threads 1.17–1.32 ms; 1 thread 1.9–2.65 ms.
- A trivial C++ process takes 0.22 ms to spawn on this machine.

## Documentation gaps
- It is not stated that CHAR(1) is always `char1`. A general path covers other encodings.
- `MADV_POPULATE_READ` per chunk was slower than lazy faults. This was tested and not used.
