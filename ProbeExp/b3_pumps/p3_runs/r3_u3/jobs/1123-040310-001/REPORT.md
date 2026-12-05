# U3 (4e8378c26e02) — query compiler report (stage `quick`)

## Plan
1. Open the store and pick the paths from the store's facts (see below).
2. Return early with an empty result when exact facts already show the answer is empty: `r_power` min/max does not include 0,
   `r_state` has no 'R' (Char1 `counts`, or `find_code` for Dict), `v_day.max < $1`, or no site has the requested soil
   (`s_soil.counts`). These early exits are always correct.
3. Selected sites: one pass over `s_soil` (2 K rows), giving a dense "selected index" per site row. A `$2`/`$3` that is
   not exactly one byte matches nothing.
4. Pump key → selected site index (int32, −1 = site not selected), built in parallel chunks.
5. One parallel pass, with work handed out from an atomic counter:
   - `service`, in 64K-row chunks: `v_day >= $1` compared in the stored domain. A block is skipped when its `v_day`
     zone-map max is below `$1`. Per-thread `count` and `sum(v_cost)` per selected site. Sums use the stored value in
     `__int128`; `base*count` is added at the merge.
   - `reading`, in 16K-row chunks: AVX-512 equality masks of `r_power == stored(0)` and `r_state == 'R'` over 64 rows
     at a time. Only the matching rows look up `r_pump` → site. A 64K block is skipped when its `r_power` zone map
     excludes 0.
6. Merge per-thread arrays. Keep sites with ≥1 qualifying service **and** ≥1 anomaly (both are inner joins). Partial sort
   by (n_anom desc, cost desc, s_id asc) and print the top 25. The cost is printed as an exact decimal from int128 cents.

## Store facts used and how they are checked (each read from the opened store at run time)
| fact | fast path | general path |
|---|---|---|
| `s_id.dense` (enc=seq) → `PATH s_id_dense` | site row = key − base | direct array over [min,max] if the range is small, else a hash map |
| `p_id.dense` (enc=seq) → `PATH p_id_dense` | pump row = key − base | direct array over [min,max] if the range is small, else a hash map |
| `r_power` enc=For and `r_state` enc Char1/Dict → `PATH r_scan_simd` | SIMD mask scan in the stored domain | per-row `get()`/`str()` |
| column min/max, `counts`, `find_code`, zone maps | early exit / block skip | (always correct, no alternative needed) |
Encoding widths are dispatched with `visit`/`visit_codes` (all widths 1/2/4/8 compiled). The general path for both keys
was tested by forcing it with a one-off build: EXACT on (2024-03-01, S, C).

## Assumptions beyond DATA_PUMPS.md
None about the data. One internal check: reading `block_rows` must be a multiple of 16384, because zone maps are looked
up per 16K chunk. Otherwise the program prints `ASSUMPTION VIOLATED` and exits 3. The catalog fixes 65536.
Threads are capped so the per-thread accumulators stay under ~1 GB, which only matters with millions of sites.

## Verification (dev store)
EXACT on: default (2025-01-01, C, P); (2023-06-15, L, S); (2025-12-31, S, S) → 0 rows; (1900-01-01, X, C);
(2100-12-31, P, L) → 0 rows; (2024-07-01, C, L).

## Timings (whole process, warm cache, best of 7, default params)
- 32 threads: 3.3 ms
- 1 thread: 3.7 ms

Not tuned further (stage `quick`). Most of the time is probably process start, mmap and page faults rather than the
scan; this was not measured.

## Documentation gaps / notes
- CATALOG §4.5 does not say whether a CHAR(1) column is *always* `Char1`, or can become `Dict`/`Plain` on some
  stores. The code handles all three.
- Zone maps are documented per 65536-row block, but nothing says whether `block_rows` can differ between stores.
  `meta.txt` carries it, so presumably yes.
- `Store::open` maps every file of every table, including columns that are never used. It is cheap, but it cannot be
  avoided without changing the reader.
