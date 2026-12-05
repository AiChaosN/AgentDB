# U4 (dc50364b80db): query compiler report — stage `quick`

## Plan
1. Parse `$1` as BIGINT and `$2`/`$3` as dates (if a value can't be parsed: error message, exit 2).
2. **Pumps of the site:** scan `pump.p_site` (50 K rows, stored domain). Skip the scan when `$1` is outside
   `[p_site.min, p_site.max]`. Collect `(p_id, pump row)` pairs and sort them by `p_id`. The rank of each pump is its
   group index `lp`.
3. If there are no pumps, `$3 <= $2`, or `reading` is empty, the output is empty.
4. **Row range on `reading`:** binary search `r_day` (`lower_bound_row($2)`, `lower_bound_row($3)`), which gives the
   contiguous slice `[rlo, rhi)`.
5. **Membership test per row:** pump row = `r_pump_stored + (r_pump.base - p_id.base)`. One bit lookup in a bitmap
   over pump rows (6 KB on the dev store, fits in L1). The rare hits read `r_day`, `r_flow`, `r_pressure` and
   `r_power` for that row only.
6. **Aggregation:** each thread keeps a group vector, plus `last_day[lp]` and an index per pump. Rows arrive in day
   order, so a `(pump, day)` group stays contiguous. A row whose day differs from the stored one starts a new group.
   Equality is checked exactly, so this is correct whatever the chunk order. Duplicate groups (from chunk or thread
   boundaries) are merged after a sort on `(lp, day)`, which is also the ORDER BY.
7. **Parallelism:** dynamic 64 K-row chunks. Thread count = `min(num_threads, N/128K)`, at least 1, so small ranges
   don't pay for creating threads.
8. **Output:** formatted into one buffer and written with a single `fwrite`, then `_exit(0)`, which skips the
   munmaps. `AVG` is computed the way DuckDB computes it for DECIMAL stored as int64:
   `(long double)sum_cents / ((long double)count * 100)` → double. It is printed as the shortest round-trip
   representation (`std::to_chars`). Sums are kept in `__int128` (DuckDB returns `sum(INTEGER)` as HUGEINT).

## Store facts relied on, and how they are checked
| fact | used for | check | if it does not hold |
|---|---|---|---|
| `r_day.sorted` (sort key `r_day,r_id`) | binary search for the row range | read from meta at run time → `PATH r_day_sorted=` | full scan with a per-row day filter on the hit rows (same aggregator, correct in any row order) |
| `p_id.dense` (`enc=seq`) | `r_pump` → pump row by subtraction, bitmap over pump rows | read from meta → `PATH p_id_dense=` | open-addressing hash on the stored `r_pump` value, with a range prefilter |
| FK `r_pump` within `[p_id.min, p_id.max]` (contract) | bounds safety of the bitmap index | `r_pump.min/max` against `p_id.min/max` | `ASSUMPTION VIOLATED`, exit 3 |
| `p_site.min/max` | skip the pump scan for absent sites | exact by the catalog | — |

Both general paths were tested on the dev store with a separate test build that forces the facts to false. The
default and two other sets were EXACT at 1 and 32 threads. `./query` itself was not changed.

## Assumptions beyond the data document
None. Encodings and widths go through `visit` for all widths. Nothing about the dev data is hard-coded.

## Correctness (dev store, `check.py`)
EXACT at T=1 and T=32 for: the default `1234 2025-06-01 2025-07-01` (63 rows), `1 1900-01-01 2100-12-31` (3878),
`2000 2024-01-01 2025-12-31` (2213), `0 2024-03-01 2024-04-01` (empty), `999999999999 1900-01-01 2100-12-31`
(empty), `777 2025-12-31 2024-01-01` (reversed range, empty) and `1500 2024-02-29 2024-03-01` (1 row).

## Timings (whole process, warm cache, minimum of 15 runs, shared machine)
| params | T=1 | T=32 |
|---|---|---|
| default (30 days) | 0.99 ms | 0.99 ms |
| site 1, 2024-01-01..2025-12-31 (whole table) | 4.20 ms | 2.10 ms |

The default is dominated by process start and `Store::open`. A 30-day slice is about 250 K rows (500 KB of `r_pump`).

## Store documentation: gaps and notes
- `Store::open` maps every file of every table (about 35 mmaps, plus reading `.exc` files) even when a query
  touches 6 columns. There is no lazy or per-column open. On sub-millisecond queries this is a visible share of the
  runtime.
- There is no access path from a pump to its readings: no secondary index and no clustering on `r_pump`. A
  "one site" query has to scan `r_pump` over the whole day slice, even though only about 1/2000 of the rows match.
- The catalog does not say whether FK columns' min/max are guaranteed to lie inside the parent's key range. The
  contract implies it, but a store fact such as "fk_ok" would make the array-index join safe without an extra check.
- The catalog does not mention the result types DuckDB produces (AVG(DECIMAL) → DOUBLE computed in long double,
  SUM(INTEGER) → HUGEINT). These matter for EXACT output, but they are DuckDB semantics rather than store semantics.
