# U2 query compiler report (stage `quick`)

## Plan
1. Parse the parameters: `$2` → days, `$3`/`$5` → cents (rounded half away from zero at 2 places, like a DECIMAL cast).
2. Return an empty result early when exact column min/max show that a predicate cannot hold: `$3 >= max(r_pressure)`,
   `$5 >= max(v_cost)`, or `$2 <= min(p_installed)`. Also when `$4` is missing from the `v_kind` dictionary.
3. Service semi-join, run in parallel over `service`. Every row with `v_kind = $4` and `v_cost > $5` marks its
   `v_pump` key in a byte array indexed by key.
4. Pump pass: a pump becomes a group if its key is marked, `p_installed < $2`, and `starts_with(p_model, $1)`. The prefix
   test is evaluated once per dictionary entry. Groups get compact ids; a key → group map (uint16 when there are fewer
   than 65535 groups, otherwise uint32) is indexed directly by the stored `r_pump` value.
5. Reading scan, run in parallel in 16K-row chunks with dynamic scheduling. Both predicates are compared in the stored
   (FOR) domain. A chunk is skipped when its block's zone map shows that no row passes the pressure test or that its
   `r_pump` range misses the group-key range. Each thread keeps its own uint32 counters per group.
6. Merge the counters, `partial_sort` for the top 20 (count desc, `p_id` asc), and print `p_id|p_model|count`.

## Store facts used and how they are checked (all read from `meta.txt` at run time)
| PATH line | fast when | general path |
|---|---|---|
| `p_model_dict` | `p_model.enc == Dict` → prefix test once per dictionary entry | per-row `str(i)` prefix test (Plain) |
| `v_kind_dict` | `v_kind.enc == Dict` → `find_code`, code compare | per-row string compare |
| `pump_key_direct_index` | key span `p_id.max - min(p_id.min, r_pump.base, v_pump.base) + 1` ≤ max(8·pump rows, 2^20) and ≤ 2^31 → direct arrays | `unordered_map` key → group |

Other facts used, which hold for every store: exact column `min`/`max` (early exits, clamping thresholds into the
stored domain), zone maps (block skipping), and FOR `base`/`width` (`visit` dispatches on every width and on Seq).
I do not rely on `p_id` being dense: groups store the pump row, and the key map is indexed by key value.
The general paths were tested by building with `-DFORCE_GENERAL`, which forces all three general paths; 4 parameter
sets came back EXACT.

## Assumptions beyond the data document
- Fewer than 2^32 rows in `reading` and in `pump` (32-bit counters and row ids). This is checked; if it fails the program
  prints `ASSUMPTION VIOLATED` and exits 3.
- Parameters are well-formed in their declared types (dates `Y-M-D`; decimals `[-]digits[.digits]`). On malformed input
  the program exits 2.

## Verification (development store)
EXACT, and identical at 32 and 1 threads, for the default and 8 other sets. These include an empty prefix with
everything selected (`"" 2100-12-31 -1.00 INSPECT -1.00`), `AQ-7`, `ZE-`, `HX-3`, the `NO-` prefix,
`NOSUCHKIND`, an installed-before of 1900-01-01, and a pressure of 1000000.00. Several of these return empty results.

## Timings (warm, whole process, min of 5; shared machine, so noisy)
| params | 32 threads | 1 thread |
|---|---|---|
| default `HX- 2016-01-01 420.00 REPAIR 2000.00` | 2.6 ms | 7.6 ms |
| `ZE- 2019-07-04 350.25 REPLACE 3000.00` | 2.9 ms | 16.7 ms |
| select-all `"" 2100-12-31 -1.00 INSPECT -1.00` | 4.3 ms | 17.9 ms |

Not optimised further (stage `quick`). Possible next steps: a persistent thread pool instead of two `parallel_for`
spawns; mapping only the needed files instead of `Store::open` mapping every column; a branch-free or AVX-512
compress kernel for the scan when about half the rows pass the pressure test.

## Documentation gaps
- The CATALOG does not say whether `base` can be greater than `min` or less than 0, or how `base` relates to the FK
  range. I handle any `base` by indexing from `min(p_id.min, r_pump.base, v_pump.base)` and checking that this is ≥ 0.
- It does not say whether a `Seq`-encoded numeric column can be the FK side (`r_pump`/`v_pump`). It is handled
  generically through `SeqAcc`.
- It does not say what `zmap` holds for blocks of tables with 0 rows. I return early on empty tables before touching it.
- Rounding of parameter casts (for example a `$3` with more than 2 decimals) is outside the store's scope and is not
  stated in params.json. I implemented DuckDB-style rounding half away from zero.
