# U3 — query compiler report (stage `quick`)

## Plan
1. Sites: evaluate `s_soil IN ($2,$3)` per site row (`str(j)`, works for any string encoding; a parameter that is not
   exactly one byte matches nothing). Qualifying sites get a dense group id.
2. `site key -> group` table over `[min(s_id.min,p_site.min), max(s_id.max,p_site.max)]`, then
   `pump key -> group` table over the union range of `p_id`, `r_pump`, `v_pump` (unmatched keys = -1, so inner-join
   semantics hold even if an FK value were missing). Built from the pump rows; no reliance on `dense`.
3. One `parallel_for` over 16K-row chunks: service chunks (`v_day >= $1` in the stored domain, count + exact sum of
   `v_cost` per group in `__int128`) and reading chunks (`r_power == 0` in the stored domain, then `r_state == 'R'`,
   count per group). Per-thread accumulators, merged at the end.
4. Keep groups with both counts > 0 (both inner joins), partial sort by `n_anom DESC, cost DESC, s_id`, top 25.
Exact early exits (empty result): no qualifying site, `$1 > v_day.max`, `0 ∉ [r_power.min, r_power.max]`,
no `'R'` in `r_state` (`.cnt`). Zone maps skip service blocks with `zmax(v_day) < $1` and reading blocks whose
`r_power` range excludes 0.

## Store facts used and how they are checked (stderr `PATH` lines)
- `site_key_direct`: key range of `s_id ∪ p_site` ≤ max(16·rows, 2^20) and ≤ 2^28 → direct array; else hash map.
- `pump_key_direct`: same test for `p_id ∪ r_pump ∪ v_pump` → direct array in the hot loop; else hash-map loop.
- `r_state_bytecodes`: `r_state` is `Char1` (or 1-byte `Dict`) → compare bytes/codes; else per-row `str(i)=="R"`.
- Encodings/widths of every numeric column are dispatched with `visit` (all widths and `Seq`); min/max and zone maps
  are used only as exact bounds.
No assumptions beyond DATA_PUMPS.md; FK validity is not even required (missing parents are dropped).

## Timings (dev store, warm cache, min of 8 runs, whole process incl. shell timing overhead)
- 32 threads: 3.2 ms; 1 thread: 12.3 ms (default parameters).
Verified EXACT: default, `2023-06-15 L S`, `2023-01-01 P L`, `1900-01-01 X P`, `2025-12-31 S S` (empty),
`2100-12-31 C L` (empty), `2024-07-01 X X` (empty).

## Documentation gaps
- CATALOG does not say whether a CHAR(1) column is *always* `Char1` or could become `Dict`/`Plain` on other stores
  (handled generally anyway).
- `.cnt` for Char1 is documented, but not whether it is guaranteed present for every store (used only when non-null).
- Nothing on the maximum magnitude of sums; I used `__int128` for the per-site cost sum to be safe.
