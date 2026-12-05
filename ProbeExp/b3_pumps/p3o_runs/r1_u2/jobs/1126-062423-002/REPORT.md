# U2 query compiler report (stage: optimize)

## Plan
1. **Threads.** Threads are created as a binary tree (thread t starts threads 2t+1 and 2t+2).
   - Effective thread count: `min(num_threads, ceil(reading.rows / 1e6))`. On the dev store that is 6 threads; a 10x store uses all 32. Using more threads on 6M rows only added spawn and merge cost.
   - There are no barriers. Each thread joins its two children and adds their count arrays into its own.
2. **Pump predicate.** Run by thread 0 on all pump rows. `starts_with($1)` is evaluated once per dictionary entry (Dict) or per row (Plain), then ANDed with `p_installed < $2`.
3. **Service semi-join.** All threads share it, in chunks of 8K rows.
   - The test `v_cost > $5` is done in the stored domain, and `v_kind` is compared by `find_code` (Dict) or as a string (Plain). Matching pump ids are compacted without branches.
   - The service flag per pump row is set with relaxed atomic byte stores.
4. **Reading scan.** All threads share it, in chunks of 16K rows; a chunk is skipped when the `r_pressure` zone-map max of its block is ≤ $3.
   - Counts are kept per pump *id slot* (`id - p_id.min`) for **every** pump, so the scan does not wait for steps 2 and 3.
   - For 1/2/4-byte widths, AVX-512 widens 16 values to u32, compares with the threshold, and `compress`es the `r_pump` values that pass into a buffer. Only those rows increment a counter, which is about 10% at $3=420.
   - Otherwise a branch-free scalar loop is used.
   - The counters for all threads live in one lazily-zeroed anonymous mmap and are never freed. Freeing per-thread `calloc` buffers caused `munmap` and TLB-shootdown stalls.
5. **Top 20.** Thread 0 keeps pumps that pass the predicate, have the service flag and have count > 0. `partial_sort` orders by count descending, then p_id ascending.
6. **Parameters.** Decimal parameters are parsed like DuckDB's VARCHAR→DECIMAL cast: rounded half away from zero to 2 places, with exponent notation accepted. I checked this against the oracle: `499.725` gives the same result as `499.73`, and `4.9973e2` is accepted.

## Store facts used (read from meta.txt at run time; PATH lines on stderr)
- `p_id_dense` (`p_id.dense`): pump row = id - min.
  - General path: an id-indexed array when `p_id_small_range` holds (range ≤ 4·rows + 2^20).
  - Otherwise a hash map, with counts kept per pump row.
- `p_model_dict` (`enc == Dict`): the prefix test runs once per dictionary entry; otherwise per row.
- `v_kind_dict` (`enc == Dict`): code compare; otherwise string compare.
- Widths and bases are handled through `visit` and the stored-domain thresholds are clamped to [min-1, max]. Column min/max are also used to skip whole phases, and `r_pressure` zone maps to skip blocks.
- All general paths were tested by forcing the flags in a test build: 25 random parameter sets each for the id-array and hash variants, all EXACT.

## Assumptions beyond DATA_PUMPS.md
None. Foreign keys reference existing pumps and there are no NULLs, as the data document guarantees.

## Timings (dev store, warm cache, whole process, minimum of 15 runs; the machine is shared)
| params | 1 thread | 32 threads |
|---|---|---|
| default | 2.19 ms | 1.57 ms |
| select all (`"" 2100-01-01 -1.00 REPAIR -1.00`) | 4.13 ms | 2.12 ms |
| `AQ-7 2020-05-01 250.00 INSPECT 1000.00` | 3.28 ms | 1.70 ms |

The previous version took 10.0 ms (1 thread) and 3.7 ms (32 threads) at the default parameters. The main problems were:
- a serial service scan;
- a single scratch counter slot, which created a store-to-load dependency chain;
- too many threads for the data size.

Verification: 190 random and edge parameter sets on the dev store, at 1/2/3/7/32/64 threads, all EXACT.

## Documentation notes
- The documentation does not say how a parameter string is converted to DECIMAL. DuckDB rounds; it does not truncate. I took this from the oracle.
- It does not say whether `r_pressure` zone maps are useful. They are not on the dev store, because the data is clustered by day.
- Pitfall with the `visit` idiom: with g++ 11, `if constexpr (std::is_pointer_v<decltype(p)>)` on a variable captured from an outer generic lambda silently evaluated false. I used overloaded function templates instead.
