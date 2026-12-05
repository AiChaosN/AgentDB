# U3 — query compiler report

## Plan
1. Site mask: `s_soil` byte in {$2,$3}. A parameter that is not one byte matches nothing.
2. Pump→site array `psite[pump_row]`: holds the site row when the site passes the soil filter, else -1.
3. Service scan, parallel over 64K-row chunks: keep rows with `v_day >= $1`, compared in the stored domain. Chunks whose zone-map max is below $1 are skipped. Each thread counts services and sums `v_cost` per site (raw values; base×count is added afterwards).
4. Reading scan, parallel over chunks: keep rows with `r_state=='R'` and `r_power` stored value equal to `0-base`. Count them per site. The scan is skipped when 0 is outside [min,max] of `r_power` or the count of `R` is 0.
5. Merge the per-thread arrays and keep sites with at least 1 service and at least 1 anomaly (both joins are inner). Partial sort by (n_anom desc, cost desc, s_id), then LIMIT 25.

## Store facts used
- `s_id.dense` → site row = key − base. Otherwise a hash map from key to row. Prints `PATH s_id_dense=fast|general`.
- `p_id.dense` → pump row = key − base. Otherwise a hash map. Prints `PATH p_id_dense=fast|general`.
- Column min/max, `counts` of `r_state`, and the service zone maps are used only to prune work. All widths and bases are dispatched with `visit`.
- No assumptions about the data beyond DATA_PUMPS.md. The FK guarantee is relied on, and the dense lookup is bounds-safe.

## Timings (dev store, warm cache, minimum of 5 runs)
32 threads: about 3.4 ms. 1 thread: about 13 ms.

## Documentation gaps
- The docs do not state whether `counts` exists for Char1 columns in a store with 0 rows.
- It is not documented that CHAR(1) is always encoded as `char1`. I used `str()`, which works for any string encoding.
