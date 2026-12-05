# U1 query compiler report (stage `quick`)

## Plan
1. Clamp `[$2,$3)` to `[r_day.min, r_day.max+1)`. Return an empty result straight away when the range is empty, when `$1` is
   not exactly one byte, or when the state byte does not occur (`r_state.cnt[b]==0`).
2. Map regions to ranks in byte order (dictionary codes when `s_region` is Dict; otherwise a sorted, de-duplicated
   list). Then build `region_of_pump[pump_row]` through `p_site -> site row`.
3. **Fast path:** `r_day` is sorted, so each calendar month in the range is a contiguous row range. Its bounds come from
   a zone-map block search followed by a binary search inside the block. Each month is cut into chunks of 8K–64K rows,
   which threads take from an atomic counter. For each row the kernel tests the state byte and looks up
   `region_of_pump[r_pump - off]`. It then adds count, power and flow to a per-thread `[month][region]` cell, in the
   stored (FOR) domain; `base*count` is added at the end. A branchless kernel is used when state selectivity is between
   12% and 97%, a branchy one otherwise. The kernel is instantiated for widths r_pump/r_power ∈ {1,2,4} and
   r_flow ∈ {1,2,4,8}.
4. **General path:** used when any fast fact fails. It scans the blocks that the `r_day` zone map does not exclude,
   decodes each column into int64 batches of 2048 rows, and filters on day and state per row. A per-day lookup table
   gives the month index, and the pump is resolved through an array or a hash map.
5. Output is region-major (code order = byte order), then year and month. Count and sum are exact integers;
   avg = `(double)sum_cents / (count*100.0)`, printed with `%.17g`.
6. Memory is bounded: per-thread cells are capped at 65536 (`months_per_batch = 65536/(G+1)`), and months are processed
   in batches if needed, with the results sorted afterwards.

## Store facts used (read from `meta.txt` via store.h at run time; each prints a `PATH` line)
| PATH name | fact checked | fast | general |
|---|---|---|---|
| `r_day_sorted` | `r_day.sorted` | month row ranges by binary search | zone-map-pruned scan + per-row day filter |
| `p_id_dense` | `p_id.dense` (+ `r_pump.min/max` within `p_id` range, else exit 3) | `pump_row = r_pump - p_id.base` | array over the `r_pump` range (if < 2^26) or hash map |
| `s_id_dense` | `s_id.dense` (+ every `p_site` within `s_id` range) | `site_row = p_site - s_id.base` | hash map |
| `s_region_dict` | `s_region.enc == Dict` (sorted, no duplicates) | codes are ranks | sort + unique of the strings |
| `r_state_byte_codes` | `r_state.enc` is Char1 or Dict of width 1 | byte compare in the kernel | general path (per-row code/str compare) |
| `reading_for_widths` | `r_pump`, `r_power` are For with width ≤ 4 and `r_flow` is For | specialised kernel | general path (`decode`) |

Also used: `r_state.counts` to short-circuit an absent state and to pick branchy vs branchless; zone maps of `r_day`; and
`min/max` of `r_day`/`r_pump`/`p_site`. In every pump lookup, an unresolved pump lands in an extra cell. If that cell is
non-empty the program prints `ASSUMPTION VIOLATED` and exits 3.

## Assumptions beyond the data document
None about the data. Sums are kept as uint64 (mod 2^64), and the stored-domain FOR offsets are added back modulo 2^64.
The result is therefore exact whenever the true sum fits in int64. For flow (|cents| < 10^10) that holds up to about
9×10^8 matching rows, and for power (|v| < 2^31) up to about 4×10^9 rows. A 10× store has 60 M rows.

## Verification
`check.py` gives EXACT for the default set, `I 2024-01-01 2025-12-31`, `F 1900-01-01 2100-12-31` and
`M 2024-02-15 2024-03-10`. It also gives EXACT for the empty cases `X …`, `$2==$3` and `$2>$3`. Test-only builds also
gave EXACT on the default plus three other sets: `-DFORCE_GENERAL` (forces every general path), `-DFORCE_HASH=1` (the
hash pump lookup) and `-DCAP_CELLS=60` (forces one month per batch, fast and general).

## Timings (dev store, warm, whole process, min of 7)
| params | 1 thread | 32 threads |
|---|---|---|
| R 2025-03-01 2025-09-01 (default) | 2.74 ms | 1.64 ms |
| I 2024-01-01 2025-12-31 (all days) | 8.18 ms | 2.06 ms |
| F 2024-05-01 2024-06-15 | 1.27 ms | 1.51 ms |
The binary is statically linked. Not done, because of the quick stage: a minimal store open that maps only the needed
files, thread-count scaling for small ranges, and `MADV_POPULATE_READ`.

## Documentation gaps
- Whether a CHAR(1) column is *always* Char1-encoded is not stated (§4 says encodings are "chosen per store from the
  data"; the Dict/Plain rule could apply). Handled generally.
- Whether the `.cnt` counts for Char1 are always present (rows==0 → empty file → `counts==nullptr`) is implied but not
  explicit; the code null-checks.
- Not stated: whether `zmap` covers Seq columns (it does: `r_id.zmap` exists), and the exact overflow bound for sums.
