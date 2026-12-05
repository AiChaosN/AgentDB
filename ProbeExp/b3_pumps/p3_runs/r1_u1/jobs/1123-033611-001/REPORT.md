# U1 — query compiler report (stage `quick`)

## Plan
1. Check the parameters first. If `$1` is not exactly one byte, or `$3 <= $2`, the result is empty and the store is never opened.
2. Open the store with `store.h` (read by absolute path, not modified).
3. If the `r_state` count for the byte is 0, the result is empty and nothing is scanned.
4. If `[$2,$3)` lies outside `[r_day.min, r_day.max]`, the result is also empty.
5. **Fast path (`r_day.sorted`):** binary-search the row range `[rlo, rhi)` on `r_day`. The zone maps find the
   block, then the search runs inside that block, so only a few pages are touched. Because the rows are sorted, every
   calendar month inside the range is a contiguous row segment, found with the same search. Segments are cut into
   chunks (16K–1M rows), and each chunk has a fixed (year, month). For each chunk:
   - AVX-512 `cmpeq` + `compress` builds a selection vector of rows where `r_state == $1`.
   - One gather `tab[r_pump - min]` gives the region rank.
   - Count, `sum(r_power)` and `sum(r_flow)` are accumulated in the stored domain, with `base*count` added at the end.
   - Results go into per-region arrays (only the regions a chunk touches are flushed).
6. `tab` is the pump→region table, indexed by the stored `r_pump` value. Threads fill it in parallel. A chunk
   counter, not a thread barrier, signals when it is complete.
7. **General path (`r_day` not sorted):** scan the whole table in 64K chunks. Filter on state and day, compute the
   month from a day lookup table, and aggregate in a per-thread hash map keyed by (month, region).
8. Merge: sort the per-chunk records by (region rank, month) and combine them with `__int128` sums.
   `avg = (long double)sum_cents / (count*100.0L)`, the same as DuckDB's decimal AVG, printed with `std::to_chars`
   (shortest round-trip form).
9. Threads used: `min(num_threads, rows_in_range/40000, #chunks)`, with dynamic chunk scheduling. The binary is
   linked statically (`-static`) to cut dynamic-loader time. Output is written with one `fwrite`, then `_exit(0)`.

## Store facts used (all read from `meta.txt` at run time; a general path exists for each)
| PATH fact | fast when | general path |
|---|---|---|
| `r_state_count_zero` | `.cnt[byte]==0` (Char1) or `find_code<0` (Dict) → empty result, no scan | scan |
| `r_day_minmax_prune` | range outside `[min,max]` → empty | continue |
| `r_day_sorted` | `r_day.sorted` → row-range binary search + month segments | full scan with a per-row day filter and a hash map |
| `s_region_dict` | Dict: code = sort rank, `dict_entry` = name | sort the distinct `str()` values per site row → rank |
| `s_id_dense` | `row = key - base` | sorted (key, rank) array + binary search |
| `p_id_dense` | `row = key - base` when filling the table | sorted (key, rank) array |
| `r_pump_range_small` | `max-min+1 <= max(4M, 16*pump rows)` → direct table | per-row binary search on (p_id, rank) |

The code handles every encoding width through `visit` and checks the `r_state` encoding: Char1, or Dict with width
1 or 2. Any other encoding prints `ASSUMPTION VIOLATED` and exits 3. Rows whose pump or site is missing (impossible
under the FK contract) go to a hidden group, so inner-join semantics still hold.

The general paths were tested on the development store with a `-DFORCE_GENERAL` test build, plus
`FORCE_BSEARCH=1` to force the binary-search pump lookup. Every set was EXACT. The shipped `./query` has none of this.

## Assumptions beyond the data document
None. Overflow is checked: per-chunk sums are int64, chunks have at most 1M rows, and the merged sums are `__int128`.

## Correctness (development store)
Every set below was EXACT at 1 and 32 threads, on both the fast and the forced-general build:
- default `R 2025-03-01 2025-09-01`
- `I 2024-01-01 2025-12-31`
- `M 1900-01-01 2100-12-31`
- `F 2024-02-29 2024-03-01`
- `F 2024-07-15 2025-02-03`
- `X …` (empty result)
- reversed range (empty result)

## Timings (warm, minimum of 15 whole-process runs; machine shared, load average about 21)
| parameters | 1 thread | 8 threads | 32 threads |
|---|---|---|---|
| default (`R`, 6 months, ~1.5M rows in range) | 2.6 ms | 0.93 ms | 1.2 ms |
| `I`, full two years | 4.9 ms | — | 3.0 ms (measured before the barrier fix) |

An earlier version used a spin barrier after building the table. Under load it took 3.8 ms at 32 threads; the chunk
counter replaced it.

## Documentation gaps
- The catalog does not say whether a CHAR(1) column is *always* `enc=char1`, or whether it could be Dict on another
  store. I handle both.
- It does not say whether zone maps exist (and are exact) when a table has fewer rows than one block. I only use them
  through `lb_row` after the `rows==0` and `min`/`max` checks.
- DuckDB's exact AVG(DECIMAL) rounding (`long double` division) is not mentioned. It matters for bit-exact DOUBLE
  output.
- `.cnt` for a 0-row table is an empty file, so `counts` is `nullptr`. That is implied but not stated; I check
  `rows==0` first.
