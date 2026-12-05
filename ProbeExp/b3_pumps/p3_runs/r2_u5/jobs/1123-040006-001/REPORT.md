# U5 query compiler report (stage `quick`)

## Plan
1. Pump side (50 K rows): `fw_major = split_part(p_fw,'.',1)` is computed once per `p_fw` dictionary entry
   (or per pump row if `p_fw` is Plain). The distinct majors are sorted in memcmp order, so group id order is the same
   as `fw_major` order (this gives the ORDER BY tie-break). Result: `gid[pump_slot]`.
2. Note predicate: `contains(r_note,$1)` is evaluated once per `r_note` dictionary entry into `note_ok[code]`.
   Empty `$1` means every note matches, so the note column is not read at all. No matching entry gives an empty result
   with no scan.
3. Date: `r_day >= $2` becomes the row range `[lower_bound_row($2), rows)`, found by binary search on the sorted `r_day`.
4. Scan of that range in 16 K-row chunks with dynamic scheduling (`parallel_for`). Per chunk there are two passes:
   - a branch-free selection vector built from `note_ok[note[i]]`;
   - for each selected row: `slot = r_pump - p_id.base`, then `g = gid[slot]`, then per-thread `cnt[g]++` and
     `sum[g] += pressure` (stored domain).

   Distinct pumps are counted with a shared per-pump `seen` byte array (relaxed atomic, check before write). Each
   pump belongs to exactly one group, so `count(DISTINCT r_pump)` per group = number of seen pumps in that group.
5. Merge the per-thread arrays and add `base*cnt` back to the sum. `avg = double(sum_cents)/(double(n)*100)`, the same
   formula DuckDB uses for an int32-backed DECIMAL. It is printed as the shortest round-trip double (`std::to_chars`).

## Store facts relied on (all read from meta.txt at run time; each prints a PATH line)
| fact | fast path | general path |
|---|---|---|
| `r_day_sorted` (`r_day.sorted`) | binary-search the row range | scan all rows with a per-row `r_day >= $2` filter (stored domain) |
| `p_id_dense` (`p_id.enc==Seq`) | `slot = r_pump - p_id.base` | key range ≤ max(4·rows, 4 M): direct array over `[min,max]`; otherwise a hash map key→row |
| `r_note_dict` (`enc==Dict`) | evaluate `contains` per dictionary entry | Plain: `memmem` per row into a byte mask (parallel), then the same scan |
| `p_fw_dict` (`enc==Dict`) | split per dictionary entry | split per pump row |

Encoding widths are dispatched with `visit`/`visit_codes`. An `r_pump` value that has no `p_id` (a violation of the FK
contract) is detected and makes the program print `ASSUMPTION VIOLATED` and exit 3. It never prints a wrong answer.

## Assumptions beyond the data document
None. The program uses the FK guarantee (r_pump → pump) but checks it per row. Sums are int64: DECIMAL(9,2) is below
10^9 cents per value, so 10^9 rows would still fit.

## Timings (dev store, warm, minimum of 7 runs, whole process)
| params | 32 threads | 1 thread |
|---|---|---|
| `sensor 2025-01-01` (default) | 2.0 ms | 2.7 ms |
| `'' 1900-01-01` (all 6 M rows) | 2.8 ms | 11.3 ms |

Checked EXACT: default, `'' 1900-01-01` (at 1 and 32 threads), `über 2025-06-01`, `zzz 2024-01-01` (empty),
`' ' 2100-12-31` (empty), `o 2025-12-31`, `'valve 3' 2024-07-15`, `ok 2024-01-01`.

## Documentation gaps
- CATALOG does not say how AVG on DECIMAL must be rounded or formatted. I took DuckDB's double(sum)/(count·10^scale).
  The DuckDB formula itself does not appear in the store documentation.
- `r_day.sorted` is called guaranteed by the sort key, but the docs do not say whether the loader could ever write
  `sorted=0` for `sort_key[0]`. The program checks the flag anyway.
- `p_fw` values are not documented as always containing a '.'. The code handles both cases: with no '.', the major is
  the whole string; with a leading '.', it is the empty string.
