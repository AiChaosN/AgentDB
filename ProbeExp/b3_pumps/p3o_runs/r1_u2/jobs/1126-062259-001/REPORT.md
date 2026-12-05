# U2 query compiler report

## Plan
1. Pump filter per pump row: `starts_with(p_model,$1)` is checked once per dictionary entry (Dict) or per row (Plain). It is combined with `p_installed < $2`.
2. Map pump id to pump row: if `p_id.dense`, the row is `id - min`. Otherwise use an id-indexed array when the id range is small, or a hash map if it is not.
3. Service semi-join: one serial scan of `service`. It keeps rows with `v_cost > $5` (compared in the stored domain) and a matching `v_kind` code (`find_code`; if the kind is missing, no rows match), then marks those pumps.
4. Qualifying pumps are those that pass both steps 1 and 3. Each gets a compact index from 1 to nq; index 0 is a scratch slot.
5. Parallel scan of `reading` by 64K-row blocks:
   - Skip any block whose `r_pressure` zone-map max is ≤ $3.
   - The fast inner loop has no branches: `cnt[idx_by_id[pump]] += (pressure > thr)`.
   - Each thread keeps its own counts; they are merged at the end.
6. Sort with partial_sort by count descending, then p_id ascending; keep 20. Groups with a count of 0 are dropped, as in the inner join.

## Store facts used (read from meta.txt at run time, PATH lines on stderr)
- `p_id_dense`: `p_id.dense`. Fast path is direct indexing; otherwise `p_id_small_range` decides between an id-indexed array and a hash map.
- `p_model_dict`: `p_model.enc == Dict`. Otherwise the model is checked per row.
- `v_kind_dict`: `v_kind.enc == Dict`. Otherwise the strings are compared per row.
- Column min/max and zone maps are used only to clamp thresholds and skip blocks. All widths are handled through `visit`.
- No assumption beyond DATA_PUMPS.md (foreign keys reference existing pumps; no NULLs).

## Timings (dev store, warm, minimum of 7 runs, whole process)
- Default parameters: 10.1 ms with 1 thread, 3.6 ms with 32 threads.
- Everything selected: 6.0 ms with 1 thread, 3.7 ms with 32 threads.

## Documentation notes
- The documentation is clear overall.
- It does not say whether the zone maps on `r_pressure` are useful on unclustered data. They are not on the dev store, but checking them is cheap.
