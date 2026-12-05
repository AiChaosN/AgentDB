# U5 query compiler report (stage `quick`)

## Plan
1. Parse `$1` (needle; may be empty) and `$2` (date, converted to days since 1970).
2. **Day range**: if `r_day.sorted`, binary-search `lower_bound_row($2)` and scan only `[lo, rows)`. Otherwise scan
   all rows in 8192-row chunks, use the `r_day` zone maps to skip or fully accept each chunk, and filter row by row
   only in mixed chunks.
3. **Note filter**: if `r_note` is `Dict`, evaluate `contains(entry, $1)` once per dictionary entry into a
   `bool[dict_size]`. If every code that has rows matches (e.g. `$1 = ''`), the note column is never read. If none
   matches, the result is empty and nothing is scanned. Otherwise (`Plain`), `find` per row.
   Rows are selected branch-free into a per-chunk selection vector.
4. **Groups**: `split_part(p_fw,'.',1)` is evaluated once per `p_fw` dictionary entry (or once per pump row if
   `Plain`). Majors are deduplicated and sorted in memcmp order to get group ids, then `group[pump_row]`.
5. **Join**: build `GG[k]` = the group of pump key `k = r_pump - r_pump.min` over `[r_pump.min, r_pump.max]`.
   If `p_id` is dense, pump row = `id - p_id.base`; otherwise the array is filled from `p_id` values. If the key
   range is huge (more than max(2^22, 16·pumps) or 2^27), a hash map from `p_id` to pump row is used instead. Keys
   with no pump map to a "trash" group. If any row lands there, the program prints `ASSUMPTION VIOLATED` and exits 3.
6. **Aggregate** per thread and per group: `count`, the sum of stored `r_pressure` (base added at the end, in
   int128), and distinct pumps. Distinct pumps use one shared `atomic<uint8_t> seen[key]`: a relaxed load, then an
   exchange only on first sight, so each pump is counted exactly once. This works because each pump belongs to
   exactly one group, which makes `count(DISTINCT r_pump)` per group equal to the number of first sightings in it.
7. Merge, drop empty groups, sort by `n DESC, fw_major` (memcmp), and print. `avg = (double)sum_cents / (n*100.0)`,
   which is DuckDB's AVG(DECIMAL) formula, printed shortest-round-trip with `std::to_chars`.
8. Work is split into 8192-row chunks handed out with an atomic counter. At most `num_threads` threads are used.

## Store facts relied on (each read from `meta.txt` at run time and reported on stderr)
| PATH line | fact | fast path | general path |
|---|---|---|---|
| `r_day_sorted` | `r_day.sorted` | binary search for the row range | zone-map skip plus a per-row day check |
| `r_note_dict` | `r_note.enc == Dict` | per-entry predicate table | per-row substring search |
| `p_fw_dict` | `p_fw.enc == Dict` | per-entry `split_part` | per-row `split_part` with a hash map |
| `p_id_dense` | `p_id.dense` (Seq) | row = id − base | fill the array from `p_id` values |
| `r_pump_range_direct` | `r_pump.max − r_pump.min` small | direct array over the key range | hash map from `p_id` to row |

Also used: `r_note.counts` (to detect all-match and none-match), `r_note.max_len` (a needle longer than it cannot
match), `r_day` zone maps, `r_pump.min/max/base`, and `r_pressure.base`.
All general paths were tested on the dev store with a test-only build (`-DFORCE_GENERAL=1` forces all five general
paths; `=2` forces all of them except the direct array). The result was EXACT for 3 parameter sets each. The shipped
binary is built without this flag.

## Assumptions beyond the data document
None. The FK `r_pump → p_id` is guaranteed by the data document and is still verified for free through the trash
group. The `r_pressure` sum is kept in uint64 in the stored domain, which is safe for DECIMAL(9,2) on any row count
below ~10^9.

## Timings (dev store, warm cache, minimum of 7 runs, whole process; the machine is shared, so these are noisy)
| params | 32 threads | 1 thread |
|---|---|---|
| `sensor` 2025-01-01 (default) | 3.0 ms | 3.2 ms |
| `''` 1900-01-01 (everything) | 3.3 ms | 7.4 ms |
| `o` 2024-06-15 | 3.1 ms | 7.2 ms |
No further tuning was done (stage `quick`). The ~3 ms floor at 32 threads is mostly process start, `Store::open`,
page faults and thread start, not the scan.

## Documentation gaps / remarks
- `Store::open` mmaps every file of every table (about 40 mappings), even for columns that are never touched. §7's
  "only the files of columns you touch are ever read" is true for page reads, but the open and mmap cost is paid for
  all files. A lazy-mapping option would help millisecond-scale queries.
- The catalog does not say whether a dictionary can contain entries with a zero count, or whether `dict_size` can
  be 0 for an empty table. The program handles both without relying on either.
- The FK-to-dense-PK recipe (§6, §8 example) indexes `fk - parent.base` without a range check. Nothing in the
  catalog says the FK column's min/max lie within the parent's key range, so a defensive bound check is needed if
  the FK contract could ever fail.
- Not a store issue: the result format of AVG over a DECIMAL (DOUBLE = sum / (count·10^scale)) has to be known
  from DuckDB. A one-line note in the task material would help.
