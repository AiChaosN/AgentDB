# U1 query compiler report (stage `optimize`)

## Plan
1. **Check the parameters first.** If `$1` is not exactly one byte, or `$3 <= $2`, the result is empty and the store
   is never opened.
2. **Open only what the query needs.** The program parses `meta.txt` itself and maps only the files of the 9 columns
   it reads (`r_pump r_day r_power r_flow r_state p_id p_site s_id s_region`). `Store::open` maps all of the store's
   roughly 60 files. The layout rules are the same as in `store.h` (`Column` and the helpers still come from
   `store.h`). This cut the open cost from 0.35 ms to 0.16 ms per process; the process floor is 0.11 ms.
3. **Empty results without a scan.** The result is empty if the `r_state` count for the byte is 0, or if the range
   lies outside `[r_day.min, r_day.max]`.
4. **Find the rows (`r_day.sorted`).** Binary-search the row range on `r_day`, using the zone maps first, then cut
   it at calendar-month boundaries (each month is a contiguous segment). The range is split into `Tw` *contiguous*
   per-thread ranges, each cut into items of at most 64K rows. A thread works through its own queue, then steals
   from the others.
   - `Tw = min(T, rows_in_range / 200K)`, and at most 12 below 16M rows.
   - Measured: page faults on the mapped columns scale only to 4–8 threads. Touching 42 MB takes 0.68 ms on 1
     thread, 0.23 ms on 8 and 0.46 ms on 32. Interleaved small items across 32 threads made this worse.
5. **Pump → region table** `tab[r_pump stored value - min]`, filled in parallel in 4K-entry chunks. Threads count
   finished chunks instead of waiting at a barrier. The direct fill is
   `codes[p_site[key - p_id.base] - s_id.base]`; otherwise a general lookup builds the table.
6. **Packed kernel.** Each selected row becomes one uint64,
   `1<<(bf+bw) | power<<bf | flow` (stored domain), added into `acc[tab[pump]]`. The field widths come from the
   recorded `max - base` of `r_power` and `r_flow` and the batch size `B`, the largest of 4096…512 that fits in 64
   bits (B = 2048 on the dev store). The accumulators are unpacked into int64 sums once at most `B` rows have been
   added since the last flush, so no field can overflow.
   - Dense states (share of rows ≥ 30%, from `r_state.cnt`): AVX-512, 16 rows per step. A byte compare gives the
     mask; `compress` writes the pump indices and packed values of the matching rows.
   - Sparse states: a branch-free 64-row compare and index compress, then a gather of only the matching rows.
   - Scatter: 4 interleaved accumulator copies when there are few groups. With many groups (> B/16), one copy is
     flushed by re-walking the batch's rows.
7. **General paths (unchanged, still tested).**
   - Unpacked kernel: selection vector plus int64 sums, used if packing does not fit, a width is 8 or `Seq`, or the
     state code is 2 bytes.
   - Unsorted `r_day`: full scan, day filter, month lookup table, per-thread hash map.
   - Dict and Plain `s_region`; binary-search joins when `p_id` or `s_id` is not dense.
8. **Threads and output.** Threads start in a binary tree (thread t starts 2t+1 and 2t+2) with 1 MB stacks, and the
   main thread waits on a counter. Per-thread scratch is allocated by the main thread. The merge uses `__int128`
   sums; `avg = (long double)sum_cents / (count*100.0L)`, printed with `to_chars`. The output is written once and the
   program exits with `_exit(0)`.

## Store facts used (each printed as a `PATH` line; a general path exists for each)
| PATH fact | fast when | general path |
|---|---|---|
| `r_state_count_zero` | `.cnt[byte]==0` (Char1) or `find_code<0` (Dict) → empty result | scan |
| `r_day_minmax_prune` | range outside `[min,max]` → empty | continue |
| `r_day_sorted` | `sorted=1` → row range by binary search, month segments | full scan with a per-row day filter and a hash map |
| `s_region_dict` | Dict: code = sort rank | sort the distinct `str()` values → rank |
| `s_id_dense` / `p_id_dense` | `row = key - base` | sorted (key, rank) arrays + binary search |
| `r_pump_range_small` | `max-min+1 <= max(4M, 16*pump rows)` → direct table | per-row binary search |
| `r_power_r_flow_max_pack` | the stored maxima of `r_power`/`r_flow` give a packing with B ≥ 512 in 64 bits, widths ≤ 4, 1-byte state code | unpacked int64 kernel |
| `r_state_sparse` | `.cnt[code] < 0.3*rows` → index-selection kernel (speed only; both kernels are exact) | dense 16-row kernel |

An `r_state` encoding other than Char1 or Dict, a numeric column with a string encoding, or a missing column or file
prints `ASSUMPTION VIOLATED` and exits 3. Packing relies on `min`/`max` being exact, which the catalog §6 says was
verified at load time.

## Assumptions beyond the data document
None. Sums are int64 per thread (≤ 64K-row items) and `__int128` after the merge.

## Correctness (development store)
I ran 12 parameter sets at 1, 3 and 32 threads, all EXACT (36/36), on each of these builds:
- the shipped build;
- `-DFORCE_UNPACKED`;
- `-DFORCE_GENERAL`, also with `FORCE_BSEARCH=1`;
- `-DFORCE_SPARSE`;
- `-DFORCE_RESCAN` (one accumulator copy, rescan flush, B = 512).

The 12 sets: the default; `I` over the full range; `M 1900-01-01 2100-12-31`; `F 2024-02-29 2024-03-01`;
`F 2024-07-15 2025-02-03`; the last day; the first days; a month boundary; `X`; a reversed range; an empty `$1`; and an
empty range. The `FORCE_*` macros are test hooks only. The shipped `./query` defines none of them.

## Timings (warm; minimum of 30 whole-process runs; machine shared, load average 27–36)
| parameters | before, 1 thread | after, 1 thread | before, 32 threads | after, 32 threads |
|---|---|---|---|---|
| default `R 2025-03-01 2025-09-01` | 2.58 ms | **1.30 ms** | 1.15 ms | **0.55 ms** |
| `I 2024-01-01 2025-12-31` (full) | 3.19 | 2.41 | 1.47 | 0.83 |
| `M 2024-04-10 2025-04-20` | 1.24 | 0.94 | 1.25 | 0.58 |
| `F 2025-06-01 2025-09-15` | 0.78 | 0.49 | 0.85 | 0.37 |
| `R 2024-01-01 2025-12-31` (full) | 8.84 | 4.49 | 1.86 | 1.13 |

## Documentation gaps
- §7 says "parallel scans fault in parallel". Measured on this machine, minor faults on one mmapped file scale only
  to about 8 threads and get slower beyond that. For 1–6M-row ranges, the thread count matters more than the kernel.
- `Store::open` maps every file of every table, about 0.2 ms per process, which is a large share of a 0.5 ms query.
  A lazy or per-column open in `store.h` would help every template.
- Whether a CHAR(1) column is always `enc=char1` (or could be Dict) is still not stated; both are handled.
- DuckDB's AVG(DECIMAL) rounding (`long double` division) is not mentioned, but it matters for bit-exact DOUBLE
  output.

Process note: the benchmark timer and scratch builds lived in `/tmp/u1b` during this stage (now deleted). Nothing
else outside this directory was written.
