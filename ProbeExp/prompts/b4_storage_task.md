# AgentDB round 4 — B4: you are the storage manager (real data)

AgentDB is a research prototype of a database that is run by AI agents instead of a DBMS. Raw data files arrive;
**you decide how and where the data is stored**, and you write the programs that do it. Later, *other* agents — who never
see the raw files, your sources or this conversation — will answer analytical SQL templates by writing C++ programs that
read **only your store**, guided only by your documentation (`CATALOG.md`) and your reader header (`store.h`).

`P=/path/to/AgentDB`, `B=$P/ProbeExp/b4_hits`, your working directory is `$B/e1_agent/`.

## Inputs
- `$B/DATA_HITS.md` — schema and exact format contract of the raw file: one wide table of web analytics page views
  (105 columns, 28 of them byte strings that may contain any byte).
- `$B/data/h1/csv/hits.tsv` — development dataset: 1.1 million rows, about 0.8 GB of TAB-separated text.
- `python3 $P/ProbeExp/bench/b4_roundtrip.py <your dir> <csv dir> <store dir>` — runs your `dump` and checks it against
  the raw file (as multisets of lines). Prints `OK` or the first difference.

## Deliverables (all inside your working directory)
1. `load.cpp` (+ any headers) and `build.sh` that builds `load` and `dump` with the system `g++` 11.4,
   `-O3 -march=native -std=c++17 -pthread` plus any flags you like. Only the C++ standard library, POSIX and compiler
   intrinsics; no third-party code.
2. `./load <csv_dir> <store_dir> <num_threads>` — reads `hits.tsv` and creates `store_dir` (it will not exist beforehand)
   holding the **complete** content of the table in whatever layout you design: files, encodings, compression, sort
   orders, dictionaries, indexes, statistics — your choice. Exit code 0 on success.
3. `./dump <store_dir> hits` — prints the table in exactly the raw spelling of DATA_HITS.md (same escaping). Rows may come
   out in any order. The store must be lossless, byte for byte, including strings that are not valid UTF-8.
4. `store.h` — header-only C++17 reader library for the store. Requirements learned from earlier rounds:
   - **Opening must be cheap and selective**: a program names the columns it needs and only those are opened / mapped;
     opening a store for a query that reads 3 columns should cost a few tens of microseconds, not scale with 105 columns.
   - Every recorded fact and statistic is readable through it; nothing silently defaults when a name is unknown.
5. `CATALOG.md` — the documentation for query agents: the physical layout, how to read every column efficiently
   (including from many threads), encodings, what statistics/facts the store records and exactly what they mean, and
   examples. Write it for an expert C++ programmer who will optimise hard against your layout. Anything not written in
   `CATALOG.md` (or evident in `store.h`) will not be known to them. Do not include a complete example query program.
6. `timeline.log` — `echo "$(date +%s) <label>" >> timeline.log` at: `start`, `first_roundtrip_ok`, `final`.
7. `REPORT.md` (short): your design and why; measured load time and store size; what you tried that did not help.
   (If you are not allowed to create this file, put its content at the end of your final message.)

## What the store is for
Read-only analytical workloads over this table: filters on dates, counters and flags, substring search in URLs and titles,
group-by on integers and on strings (often with hundreds of thousands of groups), count distinct, top-k — executed by
compiled C++ programs with up to 32 threads, each template run many times with different parameter values.
**You are not told the queries.** There are no updates after loading in this experiment.

## Hardware (it matters for your design)
AMD Ryzen 9 9950X3D (16 cores / 32 threads, AVX-512), 91 GB RAM. Storage is a **rotating disk** shared with other
users: about 100-200 MB/s sequential, and an fsync costs milliseconds. Queries run with the store in the page cache, but
a load only counts as finished when the store is on the disk, so every byte you write costs load time.

## How the store is judged (in this order)
1. **Correct and lossless** on any dataset that conforms to DATA_HITS.md. It will be validated on datasets you have not
   seen: 9x larger, and with all rows in random order. Nothing derived from the development data (row counts, value
   ranges, value sets, string dictionaries, …) may be hard-coded.
2. **Query speed it enables.** Query agents will write programs against your store; we compare them with DuckDB running
   the same SQL on its own native storage, at 32 threads and 1 thread, warm page cache.
3. **Durable load time**: wall-clock of `./load` at 32 threads **plus the time to fsync everything it wrote**, compared with
   DuckDB loading the same rows into a `.duckdb` database (which also syncs). DuckDB's database file for the development
   data is 0.32 GB.
4. **Size** of `store_dir`, compared with DuckDB's database file and with Parquet. Criteria 3 and 4 interact on this
   disk: a store several times larger than DuckDB's will also load slower than DuckDB.

## Facts: verified at load time, recorded in the store
Your loader sees every value, so it may compute properties of *this* data — sortedness or clustering of a column,
value ranges, distinct counts, dictionaries, maximum lengths, constant columns, functional dependencies — and record them
as metadata inside the store. Rules:
- Every recorded fact must be **verified while loading**, never assumed. Facts describe one store: another store built
  from other data may have different facts.
- Make each fact readable through `store.h` and document it in `CATALOG.md`, so a query program compiled once can check,
  on whichever store it opens, whether the fact holds and take a fast path only then.
- You may reorder rows if you think it pays off; then that order is a fact you created, not one you observed.

## Rules
1. Work only inside your working directory (put development stores there too, e.g. `./store_h1`). Under `$B/data/` read
   only `h1/csv/hits.tsv`. Do not read anything else under `$P/` except `$B/DATA_HITS.md` and the round-trip script (in
   particular not `$B/queries/`, `$B/params.json`, `$B/data/*/hits.duckdb`, `$B/data/parquet/`, `$P/pilot/` or other
   directories of `$P/ProbeExp/`).
2. `load` may use at most `<num_threads>` threads (it must work with 1) and at most about 24 GB of memory on an input
   9x the development size. `dump` and `store.h` must also work on such inputs.
3. The machine is shared with other agents, so timings are noisy — take the minimum of a few runs and do not benchmark
   more than you need.
4. Budget: aim for about 45 minutes. Get a correct, lossless store first, then improve the design while gains are substantial.

## Final message
Reply with a short summary: the design in a few lines, round-trip verdict, load time (1 and 32 threads, with and without
the final sync) and store size on the development data, and the list of facts the store records.
