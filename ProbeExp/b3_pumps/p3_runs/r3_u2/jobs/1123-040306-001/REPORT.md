# U2 query compiler report (stage `quick`)

## Plan
One process: parse params → open store (lean loader `lstore.h`: own meta.txt parser, mmaps only the 8 columns used,
plus the `r_pressure` zone map) → one thread pool (spawned as a binary tree) → two phases with a single barrier.
- **Phase 1** (dynamic work queue, chunks):
  - `service` chunks of 16K rows: `v_kind == $4` (dictionary code) and `v_cost > $5`, compared on the stored values.
    A match sets `svc[v_pump slot] = 1`.
  - `reading` chunks (a quarter of a 64K block each): each thread keeps its own count array indexed by `r_pump` slot;
    `cnt[pump] += (pressure > $3)`, branchless, on the stored values. Blocks whose `r_pressure` zone-map max is ≤ $3 are
    skipped.
  - The pump filter does not depend on these scans, so all of phase 1 runs in parallel at once.
- **Phase 2** (parallel over `pump` rows): `p_installed < $2`, `starts_with(p_model,$1)` (evaluated once per dictionary
  entry), `svc[p_id slot]`, then the sum of the per-thread counts. Each thread keeps its top 20 by
  (count desc, p_id asc); the main thread merges them and prints.
- Early exits with an empty result when a recorded min/max or the dictionary proves the result empty:
  `$3 ≥ r_pressure.max`, `$5 ≥ v_cost.max`, `$2 ≤ p_installed.min`, no model with the prefix, `$4` not in
  the dictionary, or an empty table.

## Store facts relied on (each read from meta.txt at run time; stderr `PATH` line)
| fact | fast path | general path |
|---|---|---|
| `p_model_dict` (`enc==dict`) | prefix test once per dictionary entry | `starts_with` on each row's string (dict or plain) |
| `v_kind_dict` (`enc==dict`) | compare codes against `find_code($4)` | compare each row's string |
| `r_pump_range_small` (`max-min < 4·pump.rows+65536`) | count array indexed by `r_pump - min` (no join in the hot loop) | hash map `p_id → pump row`, counts per pump row |
| `v_pump_range_small` (same test) | mark array indexed by `v_pump - min` | the same hash map |
| `reading_rows_fit_u32` (`reading.rows < 2^32`) | uint32 counters | uint64 counters |
| `r_pressure_zonemap` | used only when `nblocks == ceil(rows/block_rows)`, otherwise not used | |

Encodings and widths are handled by dispatching on `enc`/`width` (`visit`). Nothing assumes `p_id` dense or sorted;
the output order uses the `p_id` *values*. The loader checks that each mapped file is at least `rows·width` bytes long.
Both general paths were tested by forcing them in a separate build (`-DFORCE_GENERAL`; the delivered build does not set it): EXACT on 2 parameter sets.

## Assumptions beyond the data document
- FK values in `r_pump`/`v_pump` exist in `pump` (guaranteed). Slots that fall out of range are skipped, never read
  out of bounds.
- A decimal parameter with more than 2 fractional digits is rounded half away from zero (my understanding of DuckDB's
  CAST; not tested against the oracle). Parameters within the declared domains have ≤ 2 digits.

## Results / timings (dev store, warm cache, min of 10 runs, whole process)
- EXACT on the default and 6 other sets: the "everything" edge (empty prefix, 2100-12-31, -1.00, -1.00),
  `AQ-7` / `CALIBRATE` / 0, several empty-result edges (`NO-`, `NOSUCHKIND`, 1000000.00, 1900-01-01, `H` with a high
  threshold), and `""`/`REPLACE`/1234.56. 1 thread and 32 threads give identical output.
- Default: **1.85 ms @ 32 threads, 4.0 ms @ 1 thread**. Select-everything: 2.3 ms @ 32, 4.1 ms @ 1.
- Built `-static`, to avoid the dynamic loader's start-up cost.

## Documentation gaps
- `store.h`'s `Store::open` mmaps every file of every column (~70 open/mmap calls), and there is no way to open only
  some columns. For ms-scale queries this is a visible fixed cost, so I wrote `lstore.h`.
- The relation between `nblocks`, `rows` and `block_rows`, and the zone-map file size, is stated but not recorded as a
  per-store check; I re-check it before using zone maps.
- The catalog does not say that FK columns' min/max lie within the parent key's min/max. This follows from the FK
  guarantee, but stating it would help direct-indexed joins on non-dense keys.
- Nothing on how parameters with extra fractional digits should be rounded (a template/SQL question, not the store's).
