# U5 — query compiler report
Plan: binary-search the first row with r_day >= $2 (reading is sorted on r_day). Evaluate contains() once per r_note
dictionary entry, which gives a per-code bool. Map each pump row to a fw_major group: split_part is computed once per
p_fw dictionary entry, and groups are numbered in byte order of the major string. Scan the row range in parallel
65536-row chunks. Each thread keeps its own count and pressure sum per group, and a shared byte array marks the pumps
seen (written only when not yet set). Distinct pumps per group = number of seen pumps in that group, because each pump
belongs to exactly one group. avg = (double)sum_cents / (count*100.0). Sort by n DESC, then fw_major.

Store facts used (read from meta at run time; each prints a PATH line):
- p_id_dense: reading→pump is a direct array index. General path: hash map from id to row.
- r_day_sorted: row range from binary search. General path: full scan with a per-row date test.
- r_note_dict: note filter on dictionary codes. General path: substring search per row (Plain).
- p_fw Dict vs Plain is handled on both paths.
- Empty-result shortcut when no dictionary entry matches; filter skipped when all entries match.

No assumptions beyond DATA_PUMPS.md (FKs exist, no NULLs).
Timings (dev store, warm cache, wall clock): default parameters about 3–4 ms; full scan ($1='', 1900-01-01) about 10 ms
at 32 threads and 12–19 ms at 1 thread.
Docs: clear overall. Not stated: whether dictionary codes for an empty table or block are valid. Not stated: the
DuckDB AVG(DECIMAL) rounding behaviour (I used sum/(count*100)).
