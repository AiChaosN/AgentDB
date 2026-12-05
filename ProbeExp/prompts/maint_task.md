# AgentDB round 4 — M1: incremental maintenance of the store

AgentDB is a research prototype of a database run by AI agents instead of a DBMS. A storage agent designed a
read-optimised store for TPC-H data and wrote its loader; query agents compiled SQL into programs that read that store and
are up to 30x faster than DuckDB. The weak point: when the data changes, the store is rebuilt from the raw text files
(6 s for 11 GB of text in memory, 30 s onto the disk), while DuckDB applies a small change in 0.64 s.
**Your job: write the program that applies a change batch to an existing store without going back to the raw text.**

`P=/path/to/AgentDB`, `M=$P/ProbeExp/maint`, your working directory is `$M/agent/`.

## Inputs (read-only; copy what you need)
- `$P/ProbeExp/e1_ingest/agent/` — the storage agent's work: `CATALOG.md` (the store's documentation), `store.h` (reader),
  `load.cpp`, `dump.cpp`, `build.sh`, `REPORT.md`. You may copy and reuse any of this code.
- `$P/pilot/DATA.md` — the contract of the raw `.tbl` format (batches use the same format).
- `$P/ProbeExp/stores/agent_sf1/` — a store built by `load` from `$P/pilot/data/sf1/csv`. **Never modify it: copy it into
  your directory first** (`cp -r`), `apply` works in place on the copy.
- `$M/data/dev_b1/` and `$M/data/dev_b2/` — two development batches for SF1 (0.1% of the orders inserted, 0.1% deleted;
  `dev_b2` contains extreme values that change column widths and recorded facts). Each has
  `batch/orders.ins.tbl`, `batch/lineitem.ins.tbl` (new orders and their lineitems), `batch/orders.del.keys` (one order key
  per line: delete these orders and all their lineitems) and `after/csv/*.tbl`, the complete data set after the batch.
- `python3 $M/make_batch.py <dataset_dir> <fraction> <seed> <out_dir> [--extreme]` — makes further batches
  (`dataset_dir` = `$P/pilot/data/sf1`).
- `python3 $M/check_apply.py <store_after_apply> <after_csv_dir>` — the acceptance check, see below.

## Deliverable
`apply.cpp` (+ headers) and `build.sh` building `./apply` with `g++` 11.4 (`-O3 -march=native -std=c++17 -pthread`, any
other flags; only the C++ standard library, POSIX, intrinsics and code from the storage agent).

`./apply <store_dir> <batch_dir> <num_threads>` changes `store_dir` so that it holds the data after the batch. Exit code 0.

**Acceptance: the resulting `store_dir` must be byte-for-byte identical to the store that `load` builds from the updated
raw files** (`diff -r` clean, including `catalog.txt` with every statistic and fact). `load` is deterministic (same data in
any row order gives the same store), so this is well defined; it guarantees that every existing query program keeps
working and that no recorded fact is stale. `check_apply.py` builds that reference store with the storage agent's `load`
and compares.

The batch is always consistent: inserted order keys do not exist yet, their customers / parts / suppliers / partsupp rows
exist, deleted keys exist and are not among the inserted ones. Either part of the batch may be empty. A batch may introduce
values outside every previously recorded range (new minimum / maximum dates, larger numbers, new strings), so encodings,
dictionaries and facts may have to change exactly as `load` would choose them.

## How it is judged (in this order)
1. **Identical stores** on batches you have not seen: other seeds, a store 10x larger with a 0.1% batch, extreme batches,
   insert-only, delete-only and empty batches.
2. **Time of `./apply`** on the 10x store (60M lineitems, 7.4 GB) with a 0.1% batch at 32 threads, warm page cache — once
   with the store in memory (tmpfs) and once on a rotating disk including an fsync of what was written. To beat:
   rebuilding with `load` (6.2 s in memory, 29.6 s durable on the disk); DuckDB's in-place update takes 0.64 s.
   Writing fewer bytes matters on the disk: files that do not change should not be rewritten.
3. Memory: at most about 24 GB on the 10x store.

## Rules
1. Work only inside your working directory. Read nothing else under `$P/` than listed above (in particular not
   `$P/ProbeExp/results/` or other agents' directories). Never modify the inputs.
2. Hardware: AMD Ryzen 9 9950X3D, 16 cores / 32 threads, AVX-512, 91 GB RAM, shared with other agents (noisy timings).
3. `timeline.log`: `echo "$(date +%s) <label>" >> timeline.log` at `start`, `first_identical`, `final`.
4. Budget: about 45 minutes. Correct first (both development batches identical), then fast.

## Final message
A short summary: how `apply` works, verdict of `check_apply.py` on both development batches and on batches you generated,
measured `apply` time on SF1 (1 and 32 threads) with a breakdown, which files are rewritten and which are left alone, and
anything in the store's design that makes updates expensive. (If you cannot create REPORT.md, that summary is enough.)
