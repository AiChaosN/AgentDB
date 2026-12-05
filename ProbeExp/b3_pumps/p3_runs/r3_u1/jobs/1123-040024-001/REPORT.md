# U1 query compiler report (stage quick)

## Plan
1. If `$1` is not exactly one byte, or `$3 <= $2`, the result is empty (r_state is CHAR(1), exactly one byte).
2. Open the store. If `r_state.cnt[$1] == 0`, the result is empty and no scan runs.
3. Dimension side, built once: site row → region rank (the dict code, which is in memcmp order). An array indexed by
   the stored `r_pump` value over `[r_pump.min, r_pump.max]` maps each pump to its region rank. Slots with no pump go
   to an extra "trash" group.
4. Fast path (`r_day` sorted): use binary search to get the row range `[lo, hi)` for `[$2, $3)`. Then cut it into
   **month segments**, each with one more binary search at the first day of the next month. Inside a segment, year
   and month are constant, so the scan never reads `r_day` again. It reads only `r_state` (1 B), `r_pump`, `r_power`
   and `r_flow` (each 2 B on dev). The segments are split into chunks of 8K–64K rows and handed out dynamically
   (`parallel_for`). Each thread sums into a per-region local array, which is flushed per chunk into a global
   `[month][region]` array with relaxed atomic adds. Sums stay in the stored domain, and `base*count` is added when
   flushing.
5. Output: regions in rank order, then months in ascending order; groups with count 0 are skipped.
   `avg = (long double)sum_cents / (count*100)` (as DuckDB's decimal AVG computes it), cast to double and printed
   with `std::to_chars` (shortest round-trip).

## Store facts used and how each is checked (stderr `PATH` lines)
| fact | check | fast | general |
|---|---|---|---|
| `r_state_count_zero` | `r_state.counts[$1] == 0` (Char1 `.cnt`) | empty result, no scan | scan |
| `r_day_sorted` | `sort_key[0]=="r_day" && r_day.sorted` | binary search + month segments | scan blocks whose `r_day` zone map overlaps the range; per-row day filter; day→month lookup table |
| `s_region_dict` | `s_region.enc == Dict` | rank = code | Plain: sort the distinct strings, rank by binary search |
| `s_id_dense` | `s_id.dense && enc==Seq` | `row = v - base` | array over `[min,max]` if < 2^26 wide, else hash map |
| `p_id_dense` | reported only; the pump map is built by iterating `p_id` values, so it is correct either way | | |
| `r_pump_range_array` | `r_pump.max - r_pump.min < 2^28` | direct array | hash map per row |

The FK guarantee (every `r_pump` value has a pump) is also verified: a reading whose pump does not exist lands in the
trash group, and then the program prints `ASSUMPTION VIOLATED` and exits 3. The same happens for a `p_site` value
with no site, and if `r_state` is not Char1-encoded.
I tested the general paths (unsorted scan, Plain region ranks, hash pump map) by forcing them in a test build. Both
default and full range were EXACT.

## Assumptions beyond the data document
None. Sums are kept in int64: per group, |sum| ≤ rows × max |value|, which is far below 2^63 for INTEGER power and
DECIMAL(10,2) flow at 10× size.

## Verification (dev store, `check.py`)
All EXACT, each at 32 threads and 1 thread with identical output:
- R 2025-03-01 2025-09-01 (default, 150 rows)
- I full 2024–2025 (600 rows)
- M 1900-01-01 2100-12-31 (600 rows)
- F one day (25 rows)
- X (0 rows)
- reversed range (0 rows)
- 2024-02-29 one day
- F 2025-12-31 to 2100-12-31

## Timings (whole process, warm cache, min of 10)
| params | 32 threads | 1 thread |
|---|---|---|
| default R 2025-03..09 | 1.92 ms | 4.22 ms |
| I all of 2024–2025 | 2.39 ms | 9.02 ms |

## Documentation gaps
- The catalog does not say explicitly that a CHAR(1) column is *always* `enc=char1` (§2 implies it). I check it and
  exit 3 otherwise.
- No FK-integrity fact is recorded. For example, there is no flag saying "all r_pump values exist in p_id". The
  contract guarantees it, but a cheap recorded fact would let a program skip its own check.
- The catalog does not say which rounding DuckDB uses for AVG(DECIMAL). It is long-double sum/(count·10^scale),
  which I had to know from outside the docs.
