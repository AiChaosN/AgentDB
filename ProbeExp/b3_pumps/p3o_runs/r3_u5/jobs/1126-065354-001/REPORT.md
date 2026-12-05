# U5 query compiler report

## Plan
1. Work out the group of each pump: fw_major = split_part(p_fw,'.',1), computed once per p_fw dictionary entry
   (or once per pump row if p_fw is Plain). Each major string gets a group id; std::map keeps the strings in byte order.
2. The r_day range: `lower_bound_row(since)` on r_day, so only rows in [lo, rows) are scanned.
3. contains(r_note,$1): evaluated once per dictionary entry into a bool table. If no entry matches, no scan.
   If every entry matches, the note column is not read at all. For Plain notes: string_view::find on each row
   (the empty text matches every row).
4. Parallel scan in 64K-row chunks, using at most min(T, chunks) threads. Each thread keeps count and sum(pressure)
   per group, plus a bitmap of pumps seen. Each pump belongs to exactly one group, so count(DISTINCT r_pump) for a group
   is the number of set bits (after OR-ing the threads' bitmaps) among that group's pumps.
5. avg = sum_cents / (count*100.0), printed with %.17g. Sorted by n DESC, then fw_major in byte order (stable sort over
   map order).

## Store facts used (read at run time; a PATH line is printed for each)
- `r_day_sorted`: reading.sort_key[0]=="r_day" && r_day.sorted. Otherwise: full scan with a per-row date check.
- `r_note_dict`: r_note.enc==Dict. Otherwise: substring search on each Plain row.
- `p_fw_dict`: p_fw.enc==Dict. Otherwise: compute the major per pump row.
- `p_id_dense`: pump row = r_pump - p_id.min. Otherwise: an array over the [min,max] key range if the range is ≤ 2^28,
  else a hash map p_id→row.
- I also use the FK guarantee (every r_pump exists in pump) from the data document. On the hash path a missing key
  makes the program exit 3 with ASSUMPTION VIOLATED.
I assumed nothing about the data beyond DATA_PUMPS.md.

## Timings (dev store, warm, min of 7 runs, whole process)
- 32 threads: 2.4 ms (sensor, 2024-01-01), 4.5 ms (empty text, all rows)
- 1 thread: 5.1 ms / 13.1 ms

## Documentation notes
- The catalog does not say how DuckDB formats AVG over a DECIMAL. I used sum/(count*100.0), which gives EXACT.
- Clear and enough for this query. The one thing not stated is that the empty-string and Plain-note cases are handled
  only in user code. That is fine.
