# U1 report
Plan: if $1 is not exactly one byte, or r_state.cnt[byte]==0, or the day range is empty / outside [r_day.min,r_day.max],
the result is empty. Otherwise build region group per pump (s_region dict codes = sorted order), map r_pump value -> group via
a direct array over [r_pump.min, r_pump.max]. Because r_day is sorted, split the range into calendar-month row ranges (binary
search), cut those into 64K-row pieces, and aggregate each piece in parallel into per-region arrays (count, sum power, sum flow
cents). Then merge the partials, sort them by (region, month) and print them. SUM uses __int128; AVG = flow_cents/(count*100) computed in long double.

Facts used (each logs a PATH line):
- r_day.sorted -> month row ranges by binary search; general: block scan with zone-map skipping, per-row filter, std::map groups.
- s_region enc==Dict -> codes as ordered group ids; general: sorted std::map of strings.
- s_id.dense -> site row = id-base; general: hash map.
- p_id.dense -> pump row = id-base; general: map ids from the column. Uses a direct array if the r_pump range < 2^27, otherwise a hash map.
- r_state enc==Char1 (otherwise ASSUMPTION VIOLATED, exit 3). Per-byte counts are used to skip states that never occur.

Timings (dev store, default params, warm cache): ~2.6 ms at 32 threads, ~4.6 ms at 1 thread.
Checked EXACT on the default set plus 5 more (other states, an empty state, a reversed range, a range wider than the data).
Doc gaps: the docs do not say whether CHAR(1) columns are always Char1-encoded (I assumed so and check it). They do not say how
AVG of a DECIMAL is rounded in DuckDB (long double division matched).
