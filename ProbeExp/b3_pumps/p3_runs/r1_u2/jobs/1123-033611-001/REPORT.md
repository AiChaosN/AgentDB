# U2 query compiler report (stage: quick)

## Plan
1. **pump** (serial, small): `starts_with(p_model,$1)` evaluated once per dictionary entry (per row if `Plain`),
   `p_installed < $2` compared in the stored domain. Each candidate pump whose key lies in `[r_pump.min, r_pump.max]`
   gets a compact slot 1..Q (0 = not a candidate). key → slot via a direct `uint32` array over the r_pump key range,
   or an open-addressing hash when that range is ≥ 2^26.
2. **One parallel pass** (`parallel_for`, dynamic work items, ≤ num_threads threads):
   - service chunks (64K rows): `v_kind = $4` (dictionary code) and `v_cost > $5` (stored domain) →
     `served[slot(v_pump)] = 1` (relaxed atomic byte store; the IN-subquery is a semi-join, duplicates are harmless);
   - reading half-blocks (32K rows), blocks pruned with the `r_pressure` zone map (`zmax <= $3` → skip):
     `r_pressure > $3` → `cnt_thread[slot(r_pump)]++`.
3. Merge per-thread counts only for served slots (parallel when Q ≥ 65536), keep top 20 by
   (count desc, p_id asc) — the tie-break uses the key itself, not row order. Groups with count 0 are not emitted
   (inner join).
Early exits (empty result, no scan): `$3 >= r_pressure.max`, `$5 >= v_cost.max`, `$2 <= p_installed.min`,
`$4` not in the v_kind dictionary, no candidate pump, any table empty.

Parameters: `$3`/`$5` parsed exactly to cents (extra fractional digits rounded half away from zero, which I believe
is DuckDB's cast behaviour; NOT verified — `420.005` is EXACT but the oracle gives the same rows for 420.00 and 420.01,
so that test does not distinguish rounding from truncation. Declared domains use 2 decimals, so this should not matter); `$2` parsed and validated as a Gregorian date; `$1`/`$4` compared as raw bytes.

## Store facts relied on (all read from the store at run time)
| fact | use | check / PATH line |
|---|---|---|
| `p_model.enc == Dict` (sorted dict) | prefix test per entry | `PATH p_model_dict=fast/general` (general: per-row `str(i)`) |
| `v_kind.enc == Dict` | equality on code; `find_code` = −1 ⇒ empty | `PATH v_kind_dict=fast/general` (general: per-row string compare) |
| `r_pump.min/max` range < 2^26 | direct key→slot array | `PATH r_pump_key_range_direct=fast/general` (general: hash table) |
| column `min`/`max`, `base`, `width` | clamp thresholds into the stored domain; early exits | always present (verified by loader) |
| `r_pressure` zone maps | skip blocks with `zmax <= $3` | always present for numeric columns |

Not relied on: `p_id` density/`Seq`, pump row order, `r_day` order, FK coverage. Keys are matched by value, so a pump
row referenced by no reading, or an r_pump/v_pump value with no pump row, is handled correctly. No property beyond
the data document and the catalog is assumed.

## Timings (dev store, warm, min of 7 whole-process runs, includes shell spawn)
| params | 32 threads | 1 thread |
|---|---|---|
| default `HX- 2016-01-01 420.00 REPAIR 2000.00` | 2.7 ms | 7.9 ms |
| `'' 2100-12-31 -1.00 INSPECT -1.00` (everything) | 3.3 ms | 6.4 ms |
| `H 2019-07-15 237.45 CALIBRATE 1500.50` | 2.6 ms | 11.9 ms |

The 1-thread time is dominated by the branchy inner loop (`slot != 0 && pressure >= t` mispredicts when ~half the rows
pass); a branchless increment into a trash slot or an AVX-512 gather version would likely help. Not done: the quick
stage stops at correctness.

## Verification
check.py EXACT for the default and 9 other sets: `'' 2100-12-31 -1.00 INSPECT -1.00`, `H 2019-07-15 237.45 CALIBRATE
1500.50`, `HX-3 2020-02-29 420.005 REPAIR 2000.00`, `AQ-7 2022-05-01 310.20 FLUSH 800.00`, `ZE- 2018-03-03 455.55
REPLACE 3500.00`, `MZ- 2014-12-31 199.99 INSPECT 25.00`, plus empty-result edges (`NO-`, `NOSUCHKIND`, `1900-01-01`,
pressure `1000000.00`, `AQ-7 2012-01-01`).

## Documentation gaps
The catalog was sufficient for this template; nothing found wrong. Minor gaps:
- It does not say that `zmap`/`data` are `nullptr` for tables with 0 rows (store.h maps empty files to `nullptr`),
  so code must not touch zone maps when `rows == 0` (this program exits early then).
- It does not say whether `min`/`max` of an FK column may be used to size a key-indexed array (they can, by
  definition). This program uses `r_pump.min/max` as the key domain, not `p_id`'s, so it does not depend on FK
  coverage or `p_id` density.
- No guidance on how parameter literals with more than 2 decimals are cast (rounded or truncated); not verified here.
