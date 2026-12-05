# U3 query compiler report (stage quick)

## Plan
1. Site filter: `site_ok[row] = s_soil ∈ {$2,$3}` (byte strings; a non-1-byte parameter matches nothing). If no site
   matches, the scans are skipped.
2. Map each pump row to its site row, or -1 when that site is not selected (`site_of_pump`).
3. Anomalies: a parallel scan over the `reading` blocks (`parallel_for`, per-thread site arrays). Blocks whose `r_power` zone
   map excludes 0 are skipped, and the scan is skipped entirely when `r_power` min/max excludes 0 or `counts['R']==0`.
   The comparison is done in the stored domain (`pw[i]==0-base && state[i]=='R'`).
4. Services: a parallel scan over `service`. Blocks with `zmax(v_day) < $1` are skipped. Count and cost sum
   (int64 cents) per site.
5. Keep sites with n_anom>0 and n_service>0 (inner joins), partial_sort on (anom desc, cost desc, s_id asc), top 25.

## Store facts used (read from meta at run time)
- `s_id.dense`: `PATH s_id_dense=fast` → site row = p_site - base; otherwise a hash map id→row.
- `p_id.dense`: `PATH p_id_dense=fast` → pump row = r_pump/v_pump - base; otherwise a hash map.
- `r_state.enc == Char1`: `PATH r_state_char1=fast` → raw byte compare; otherwise `str(i)`.
- Zone maps and min/max of `r_power` and `v_day` are used only for skipping, which is always safe.
- Out-of-range FK lookups → `ASSUMPTION VIOLATED` and exit 3 (should not happen, per the data contract).

## Assumptions beyond the data document
None.

## Timings (dev store, warm, min of 5, default params)
- 32 threads: 3.7 ms. 1 thread: 12.5 ms.

## Documentation notes
The catalog is clear. It does not state whether `counts` for Char1 is always present when enc=char1. I assumed it is
(store.h maps it for both enc=dict and enc=char1).
