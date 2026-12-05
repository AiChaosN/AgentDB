# U3 query compiler report
Plan: map selected sites (s_soil byte in {$2,$3}; a param that is not exactly 1 byte matches nothing) to compact
indices; build pump_row -> selected-site index. One parallel_for over 64K-row chunks of `service`
(v_day >= $1 -> count, sum cost in cents) and of `reading` (r_power==0 && r_state=='R' -> count), per-thread arrays,
merged; keep sites with both counts > 0 (inner joins); partial_sort top 25 by (n_anom desc, cost desc, s_id).
Store facts used (read at run time):
- `s_id.dense`, `p_id.dense` -> array-index FK joins (PATH lines); else hash maps (general path).
- zone maps of r_power (skip chunks with no 0) and v_day (skip chunks with max < $1); r_state Char1 counts ('R' absent -> no anomalies);
  r_power min/max (0 out of range -> no anomalies). Encodings dispatched via visit().
- FK targets missing -> `ASSUMPTION VIOLATED`, exit 3 (contract says it cannot happen).
Assumptions beyond the data doc: none. Cost sums in int64 cents.
Timings (dev store, warm, min of 5): 32 threads ~3.2 ms, 1 thread ~11.7 ms.
Docs: clear; fine. Minor: not stated whether zone maps exist for Char1 columns (not used).
