# U5 — query compiler report (stage quick)

## Plan
1. pump side: compute fw_major = split_part(p_fw,'.',1) once per p_fw dictionary entry (or per row if Plain) -> group id;
   build `group_of_pump[pump_row]`.
2. reading: the row range is `[r_day.lower_bound_row($2), rows)`. contains() is evaluated once per r_note dict entry
   (memmem per row if Plain; skipped when $1 is empty).
3. Parallel scan in 64K-row chunks: per thread count[g], sum of stored pressure[g], and a seen byte per pump row.
   COUNT(DISTINCT r_pump) = number of seen pumps in each group (each pump belongs to exactly one group). Merge, sort by n desc, fw_major (memcmp order).
4. avg = (sum_cents)/n/100.0, printed shortest round-trip with 15–17 significant digits.

## Store facts used (read from meta.txt at run time, each printed as a PATH line)
- `p_id.dense` -> pump_row = r_pump - p_id.base; otherwise (general) a sorted (key,row) vector with binary search.
- `r_day.sorted` -> binary search for the start row; otherwise (general) scan everything and filter r_day per row.
- `r_note.enc == Dict` -> per-entry match table; otherwise (general) substring search on each Plain row.
- p_fw Dict vs Plain and every column's width/base are handled through visit/visit_codes.
Nothing else is assumed beyond DATA_PUMPS.md (FKs exist, so every r_pump resolves to a pump).

## Timings (dev store, warm cache, min of 5, whole process)
- 32 threads: ~5 ms; 1 thread: ~10 ms ($1='', $2=2024-01-01, i.e. everything selected).

## Verification
check.py EXACT for: (sensor, 2025-01-01), ('', 2024-01-01), ('é', 2024-06-15), ('zzz', 2025-01-01), ('e', 2030-01-01), ('al', 1999-03-03).

## Documentation gaps
- How DuckDB's AVG over DECIMAL gets rounded to DOUBLE isn't documented; sum/count/100.0 matched here.
- Not stated whether dictionary entries can contain the empty string or how a store with 0 pump rows lays out dict files (these cases are handled anyway).
