# U3 query compiler report (stage quick)

## Plan
1. `site`: test the soil filter per row (`s_soil` byte ∈ {$2,$3}; a parameter that is not exactly one byte never
   matches). Each selected site gets a compact slot.
2. `pump`: build an array from pump to slot (`p_site` → site slot, through the `s_id` key map).
3. One `parallel_for` over 16K-row chunks of `reading` and `service` together, with per-thread counters:
   - `reading`: `r_state = 'R' AND r_power = 0`. AVX-512 compares 64 rows at once when the column widths are
     (1-byte codes, 2-byte power), with a scalar fallback for other widths. Each set bit looks up the pump slot
     and increments `n_anom`. A chunk is skipped when the `r_power` zone map excludes 0.
   - `service`: build a selection vector for `v_day >= $1` (skipped when $1 ≤ min; chunk skipped by zone map), then
     look up the pump slot and add up `count` and `cost` in the stored domain (`base*count` is added at the merge).
4. Merge the counters. Keep only sites with both `n_anom > 0` and `n_service > 0` (the two inner joins), then
   `partial_sort` by (n_anom desc, cost desc, s_id asc) and output 25 rows.

## Store facts relied on (all read at run time)
| fact | use | if it does not hold |
|---|---|---|
| `s_soil.enc == Char1` (`PATH s_soil_char1`) | byte test | `str(i)` comparison |
| `s_id.dense` (`PATH s_id_dense`) | site row = key − base | hash map key→slot |
| `p_id.dense` (`PATH p_id_dense`) | pump slot array indexed by key − base | array over [min,max] (if < 2^26), else hash map |
| `r_state.enc ∈ {Char1, Dict}` (`PATH r_state_codes`) | compare codes ('R' byte / `find_code("R")`) | per-row `str(i)` |
| `r_state.counts['R']`, `r_power.min/max`, `v_day.max` | empty result shortcuts | n/a (exact facts) |
| zone maps of `r_power`, `v_day` | chunk skipping | n/a (exact per block; every block of a chunk is checked) |
| `r_pump`/`v_pump` min/max within `p_id` min/max | bounds safety for direct indexing | `ASSUMPTION VIOLATED`, exit 3 |
Encodings and widths are always dispatched with `visit` / `visit_codes`. The program needs no sortedness.

## Assumptions beyond the data document
None. FKs reference existing rows (guaranteed), and that is also checked through min/max.

## Timings (dev store, warm, best of 10, default parameters, whole process)
32 threads: 2.5 ms; 1 thread: 2.7 ms. The anomalies are rare (≤ ~30 per site). Most of the time goes to process
start-up and to page-faulting about 18 MB (`r_state` + `r_power`).

## Validation
EXACT on: default; (2023-06-15, L, S); (1900-01-01, S, S); (2025-12-31, P, X) → empty; (2100-12-31, X, C) → empty;
(2024-07-01, X, X) → empty; (2024-01-01, "", C). The 1-thread output is identical to the 32-thread output.

## Documentation gaps
- The catalog does not say whether a `CHAR(1)` column is *always* `Char1` (§4 says "chosen per store"), so a general path is kept.
- It does not say whether `block_rows` is fixed at 65536 for every store (the code does not depend on it).
- A `Seq` encoding for non-key numeric columns (e.g. `r_power`) is allowed in principle; it is handled through `SeqAcc`.
