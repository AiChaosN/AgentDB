# AgentDB round 3 — B3: you are the storage manager

AgentDB is a research prototype of a database that is run by AI agents instead of a DBMS. Raw data files arrive;
**you decide how and where the data is stored**, and you write the programs that do it. Later, *other* agents — who never
see the raw files, your sources or this conversation — will answer analytical SQL queries by writing C++ programs that read
**only your store**, guided only by your documentation (`CATALOG.md`) and your reader header (`store.h`).

`P=/path/to/AgentDB`, `B=$P/ProbeExp/b3_pumps`, your working directory is `$B/e1_agent/`.

## Inputs
- `$B/DATA_PUMPS.md` — schema and exact format contract of the raw files (4 tables of pump telemetry).
- `$B/data/s1/csv/*.tbl` — development dataset: 4 tables, about 350 MB, `|`-separated text.
- `python3 $P/ProbeExp/bench/e1_roundtrip.py <your dir> <csv dir> <store dir> site pump reading service` — builds
  nothing; runs your `dump` on every table and checks it against the raw file (as multisets of lines). Prints `OK` or the
  first difference.

## Deliverables (all inside your working directory)
1. `load.cpp` (+ any headers) and `build.sh` that builds `load` and `dump` with the system `g++` 11.4,
   `-O3 -march=native -std=c++17 -pthread` plus any flags you like. Only the C++ standard library, POSIX and compiler
   intrinsics; no third-party code.
2. `./load <csv_dir> <store_dir> <num_threads>` — reads the 4 `.tbl` files and creates `store_dir` (it will not exist
   beforehand) holding the **complete** content of all 4 tables in whatever layout you design: files, encodings,
   compression, sort orders, dictionaries, indexes, statistics — your choice. Exit code 0 on success.
3. `./dump <store_dir> <table>` — prints that table in exactly the raw `.tbl` spelling of DATA_PUMPS.md (decimals with two
   fractional digits, dates `YYYY-MM-DD`, no trailing delimiter). Rows may come out in any order. The store must be lossless.
4. `store.h` — header-only C++17 reader library for the store (open/mmap, locating tables and columns, decoding,
   reading the metadata described below). Query agents will `#include` it. Keep it dependency-free.
5. `CATALOG.md` — the documentation for query agents: the physical layout, how to read every column efficiently
   (including from many threads), encodings, what statistics/facts the store records and exactly what they mean, and
   examples. Write it for an expert C++ programmer who will optimise hard against your layout. Anything not written in
   `CATALOG.md` (or evident in `store.h`) will not be known to them.
6. `timeline.log` — `echo "$(date +%s) <label>" >> timeline.log` at: `start`, `first_roundtrip_ok`, `final`.
7. `REPORT.md` (short): your design and why; measured load time and store size; what you tried that did not help.

## What the store is for
Read-only analytical workloads: scans with filters, aggregates, joins, group-by, order-by, `LIKE` on strings, over any of
the 4 tables, executed by compiled C++ programs with up to 32 threads. **You are not told the queries.** There are no
updates after loading in this experiment.

## How the store is judged (in this order)
1. **Correct and lossless** on any dataset that conforms to DATA_PUMPS.md. It will be validated on datasets you have not seen:
   10x larger, and with all rows in random order. Nothing derived from the development data (row counts, key ranges,
   value sets, string dictionaries, …) may be hard-coded.
2. **Query speed it enables.** Query agents will write programs against your store; we compare them with DuckDB running
   the same SQL on its own native storage, at 32 threads and warm page cache.
3. **Load time**: wall-clock of the whole `./load` process at 32 threads, warm page cache, compared with DuckDB loading the
   same files into a `.duckdb` database.
4. **Size** of `store_dir` on disk, compared with DuckDB's database file and with Parquet.

## Facts: verified at load time, recorded in the store
Your loader sees every value, so it may compute properties of *this* data — sortedness or clustering of a column,
key density and range, min/max, distinct counts, string dictionaries, maximum lengths, functional dependencies — and
record them as metadata inside the store. Rules:
- Every recorded fact must be **verified while loading**, never assumed. Facts describe one store: another store built
  from other data may have different facts (e.g. shuffled input is not sorted).
- Make each fact readable through `store.h` and document it in `CATALOG.md`, so a query program compiled once can check,
  on whichever store it opens, whether the fact holds and take a fast path only then.
- You may reorder rows (e.g. sort a table) if you think it pays off; then that order is a fact you created, not one you observed.

## Rules
1. Work only inside your working directory (put development stores there too, e.g. `./store_s1`). Under `$B/data/`
   read only `s1/csv`. Do not read anything else under `$P/` except `$B/DATA_PUMPS.md` and the round-trip script
   (in particular not `$P/pilot/`, `$P/ProbeExp/e1_ingest/`, `$B/queries/` or `$B/data/*/pumps.duckdb`).
2. `load` may use at most `<num_threads>` threads (it must work with 1) and at most about 24 GB of memory on an input
   10x the development size. `dump` and `store.h` must also work on such inputs.
3. Hardware: AMD Ryzen 9 9950X3D, 16 cores / 32 threads, AVX-512, 91 GB RAM; the machine is shared with other agents, so
   timings are noisy — take the minimum of a few runs and do not benchmark more than you need. Disk is plentiful.
4. Budget: aim for about 40 minutes. Get a correct, lossless store first, then improve the design while gains are substantial.

## Final message
Reply with a short summary: the design in a few lines, round-trip verdict, load time (1 and 32 threads) and store size on
SF1, and the list of facts the store records.
