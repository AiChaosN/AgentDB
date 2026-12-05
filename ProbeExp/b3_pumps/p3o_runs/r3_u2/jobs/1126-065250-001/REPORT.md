# U2 — report

## Plan
1. Pump pass (serial; there are only a few pumps): evaluate `starts_with` once per p_model dictionary entry (or per row if
   the column is Plain) together with `p_installed < $2`, giving a bitmap over pump rows.
2. Service pass (serial): rows with v_kind = $4 (dictionary code, or a string compare if Plain) and v_cost > $5 mark their
   pump row as selected if it passed step 1. This semi-join is the `IN (subquery)`; duplicate services do not matter.
3. Selected pumps get a dense slot number, stored in an int32 array indexed by the stored r_pump value.
4. Parallel scan of `reading` by block. Zone maps on r_pressure skip blocks with max <= $3 and drop the compare where
   min > $3. The predicate runs in the stored domain. Counts are kept per thread and merged at the end.
5. Partial sort for the top 20 (count desc, p_id asc). Pumps with 0 high readings produce no group (inner join).
Parameters: decimals are parsed exactly into cents (rounded half away from zero past 2 digits); the date is parsed with `date()`.

## Store facts used
- `p_id.dense` → pump row = id - base (`PATH p_id_dense`). Otherwise binary search on p_id, which is sorted because
  it is pump's sort key.
- `r_pump.max - base < 2^28` → direct slot array (`PATH r_pump_range_small`). Otherwise a hash map.
- Encodings (Dict or Plain, width) are dispatched at run time with `visit`; zone maps and min/max are exact (documented).
- Nothing else is assumed beyond DATA_PUMPS.md (FKs valid, no NULLs).

## Timings (dev store, warm, min of 7)
- Default params: 3.5 ms at 32 threads, 8.6 ms at 1 thread.
- Worst case (empty prefix, every pump passes, pressure -1): 6.4 ms at 32 threads, 18.9 ms at 1 thread.

## Documentation gaps
- It does not say explicitly that the table's sort key is guaranteed `strict` for PK tables. I rely only on it being
  sorted, plus PK uniqueness from the data document.
- Rounding of parameter casts is not a store issue, but it is unspecified. I followed DuckDB (round half away from zero).
