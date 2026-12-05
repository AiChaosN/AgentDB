<!-- Written by the B3 storage agent; the harness did not let the sub-agent create this file, so the coordinator saved it verbatim from the agent's final message. -->

**Design and why**
- **Column store with plain typed arrays.** Query programs get raw pointers, can vectorise, and can split rows across 32 threads without locking.
- **Whole-byte widths, no bit packing.** Each column stays a simple array that's fast to scan. On SF1 every `reading` column is at most 2 bytes per row, about 13 bytes per row in total.
- **Implicit dense keys.** Primary keys cost no space, and joins become array indexing.
- **Sorted dictionaries.** LIKE is evaluated once per distinct value; GROUP BY, ORDER BY and range filters work directly on the codes. Stored per-code row counts answer an unfiltered `COUNT(*) GROUP BY` without a scan.
- **`reading` sorted by `(r_day, r_id)`.** A date filter becomes a binary-searched row range, and the per-block min/max of `r_day` are tight.
- **Loader pipeline:**
  1. Split the file into chunks at line breaks and count rows in parallel.
  2. Parse in parallel, building per-chunk string dictionaries.
  3. Merge them into sorted global dictionaries.
  4. Shrink each column to its final width.
  5. If the input isn't already in key order, sort it: bucket rows on the top bits of a 64-bit key, sort each bucket, then move each column into buckets and reorder within each bucket.
  6. One statistics pass.
  7. Write the files from memory, several in parallel.

  A persistent thread pool uses at most `<num_threads>` threads, counting the main thread.

**Measurements** (warm cache, shared and noisy machine)

| Input | Threads | Load time | Peak memory | Store size |
|---|---|---|---|---|
| SF1 | 32 | 0.107 s | 0.64 GB | 87.7 MB |
| SF1 | 1 | 0.481 s | 0.64 GB | 87.7 MB |
| SF1, shuffled | 32 | 0.147 s | 0.64 GB | identical |
| 10x synthetic (3.7 GB), shuffled | 32 | 1.37 s | 6.5 GB | 1.24 GB |
| 10x synthetic, already in key order | 32 | 0.82 s | 6.5 GB | 1.24 GB |

- **What the 10x set shows:** in my 10x set `r_pump` needs 4 bytes because there are 500,000 pumps. `r_id` is stored explicitly there because my synthetic ids don't follow day order; real data may differ.
- **Example query:** a 3-table join with a date range, LIKE and GROUP BY runs in about 2 ms warm on SF1 at 32 threads. Its result matches a separate Python evaluation of the raw files.

**What did not help, or was replaced**
- **Writing output through shared file mappings** managed only about 0.7 GB/s per column because of page faults. Filling memory buffers and writing files in parallel brought the SF1 load from 0.33 s to 0.11 s.
- **Reordering each column with random reads after the sort** took 1.23 s on the 10x shuffled set. The bucketed approach cut that to 0.65 s. Shrinking columns before reordering (12 instead of 41 bytes per row) cut it to 0.30 s. Total 10x shuffled load fell from 2.46 s to 1.37 s.
- **More parse threads:** parsing gains nothing from 16 to 32 threads (0.38 s vs 0.37 s at 10x). It is limited by memory bandwidth and page faults, so I did not write a specialised per-table parser.
- **Left out on purpose:** bit packing, run-length encoding of the sorted `r_day`, and general compression. They would shrink the store but make every scan decode.
- **No fsync:** `load` does not flush to disk. Right after a load, queries can be slow while the new pages are still being written out; the example query took 80–160 ms then and about 2 ms after a `sync`.

Files are in `/path/to/AgentDB/ProbeExp/b3_pumps/e1_agent/`:
- `load.cpp`
- `dump.cpp`
- `store.h`
- `build.sh`
- `CATALOG.md`
- `timeline.log`
- `examples/example_query.cpp`
- `testdata/gen_edge.py`
- `store_s1/`

I deleted the large test datasets and their stores; only `store_s1` remains.
