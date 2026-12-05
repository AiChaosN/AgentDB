<!-- Written by the B4 storage agent; the harness did not let the sub-agent create this file, so the coordinator saved it verbatim from the agent's final message. -->

**Design and why**
- **Two files:** `hits.bin` holds all arrays (64-byte aligned, each followed by at least 64 zero bytes so SIMD reads past the end are safe). `hits.meta` is text and holds every fact. Few files keep fsync cost low on the rotating disk. `store.h` maps lazily and parses only the requested column sections.
- **Sort by (CounterID, EventDate, EventTime):** this turns CounterID and date-range filters into binary-searched row ranges and makes the per-block min/max codes selective.
- **Code arrays everywhere:** each column is a plain, aligned array of codes in the order of the values. Integers use `base + code`, or a sorted 64-bit dictionary when that gives narrower codes for at most 25% more space (UserID, URLHash, RefererHash end up as dense 4-byte codes). Strings use sorted dictionaries. Query programs can therefore aggregate into flat arrays indexed by code and evaluate string predicates once per distinct string.
- **String dictionaries:** blocks of 16 entries, each storing the bytes it shares with the previous entry once, then a per-column canonical Huffman code (at most 12 bits per byte). Decoding runs at 0.43–0.6 GB/s per thread; the URL dictionary decodes fully in about 10 ms on 32 threads.
- **Lossless handling:**
  - Strings are deduplicated on their escaped spelling and unescaped once per distinct value.
  - Non-canonical integer spellings are stored as exceptions so `dump` reproduces them exactly.
  - Malformed input makes `load` exit with a non-zero code.
- **Load pipeline:**
  - Parallel newline count, then parallel parsing with a dictionary per input chunk.
  - Global sort of the string dictionaries, then per-column encoding.
  - Each section is written as soon as it is ready and its write to disk starts immediately, so the disk works while the CPU still encodes.
  - The load ends with fdatasync of both files and the directory.

**Measurements** are as in the summary above, plus:
- Where the size goes: Referer dictionary 29.6 MB, Title 24.8 MB, URL 22.6 MB, OriginalURL 11.2 MB, string codes 22 MB, integer codes about 150 MB.
- Peak memory: 1.6 GB at 1x, including the 0.8 GB mapped input, so roughly 14 GB is expected at 9x (limit 24 GB).

**Tried and rejected**
- **Front coding alone:** 338 MB, and only about 20% saving on Title (Cyrillic text). Adding Huffman brought it to 296 MB and also shortened the load.
- **A size-only choice of integer encoding:** it left UserID and the hash columns as 8-byte values. I switched them to dense 4-byte codes for faster GROUP BY at a cost of about 1 MB.
- **Bit-packing all codes:** would save about 58 MB more (−20%). Rejected because every query would need an unpack step, query speed ranks above size, and the store is already smaller than DuckDB's.
- **Row-count tables for large dictionaries:** about 15 MB for little gain, since dense codes already make unfiltered group counts one cheap pass.
- **Pre-loading the whole input file at mapping time:** it runs serially and was slower, so I removed it.
- **Starting disk writes early:** this one helped; the 1-thread load including sync fell from 4.31 s to 3.71 s.

Files are in `/path/to/AgentDB/ProbeExp/b4_hits/e1_agent/`:
- load.cpp
- dump.cpp
- store.h
- build.sh
- CATALOG.md
- timeline.log
- store_h1/ (development store)
