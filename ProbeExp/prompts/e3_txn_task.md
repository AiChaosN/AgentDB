# AgentDB round 2 — E3: you are the transaction engine

AgentDB is a research prototype of a database run by AI agents instead of a DBMS. For a fixed set of transaction
templates (like stored procedures), **you design the storage and write the native code that executes them** — with the
atomicity and crash recovery a database must provide. Your implementation will be compared with SQLite.

`P=/path/to/AgentDB`; your working directory is `$P/ProbeExp/e3_txn/agent/`.

## Inputs
- `$P/ProbeExp/e3_txn/TXN_SPEC.md` — **the specification**: commands, stream format, exact semantics, durability and
  atomicity requirements, dump format, and the harness. Read it first, completely.
- `$P/pilot/DATA.md` — schema and raw `.tbl` format (only customer, orders, lineitem matter).
- `$P/pilot/data/sf1/csv/` — the development initial data (SF1: 150k customers, 1.5M orders, 6M lineitems).
- The harness in `$P/ProbeExp/e3_txn/harness/` (reference, stream generator, dev stream with expected results, crash test).

## Deliverables (in your working directory)
1. C++ sources and `build.sh` that builds `./txn` with the system `g++` 11.4 (`-O3 -march=native -std=c++17 -pthread`
   plus any flags). Only the C++ standard library, POSIX and intrinsics; no third-party code, no SQLite.
2. `timeline.log`: `echo "$(date +%s) <label>" >> timeline.log` at `start`, `first_dev_stream_correct`,
   `first_crash_test_ok`, `final`.
3. `REPORT.md` (short): data structures, log/commit/recovery design, how atomicity is ensured, your measurements,
   assumptions you make beyond the spec and how they are guarded, what did not help.

## How it is judged (in this order)
1. **Correct.** Identical results and identical final `dump` to the reference on streams and initial data you have not
   seen (other seeds, 10x longer streams, initial data 3x larger, rows of the input files in random order). Nothing
   derived from the development data (row counts, key ranges, …) may be hard-coded; check any property you exploit at
   load time and keep a correct general path.
2. **Crash-safe.** `crash.py` must pass at arbitrary kill points (during `run`, including very early and very late),
   in default and `--fsync` mode.
3. **Throughput of `run`** on a 1,000,000-transaction stream on SF1, default durability, warm page cache — reported both
   as whole-process wall-clock and as steady state (minus the time of `run` on an empty stream, which we report separately
   as start-up/recovery time). Secondary: `--fsync` throughput, `load` time, size of `db_dir`.
   The baseline is SQLite 3.51 via its C API with prepared statements, WAL, `synchronous=NORMAL`, indexes on the keys and
   on `orders(o_custkey, o_orderdate, o_orderkey)`.

## Rules
1. Work only inside your working directory (db directories and test outputs too). Under `$P/pilot/data/` read only
   `sf1/csv`. Do not read anything else under `$P/ProbeExp/` except `e3_txn/TXN_SPEC.md` and `e3_txn/harness/`, and do not
   modify the harness.
2. At most about 16 GB of memory with initial data 3x SF1. Any number of threads, but the result must equal serial
   execution in stream order.
3. Hardware: AMD Ryzen 9 9950X3D, 16 cores / 32 threads, 91 GB RAM, shared with other agents (timings are noisy; take the
   minimum of a few runs; don't benchmark more than needed).
4. Budget: aim for about 45 minutes. Correct first (dev stream + dump), then crash-safe, then fast.

## Final message
A short summary: data structures and commit/recovery design in a few lines, dev-stream and crash-test verdicts, your best
measured `run` time on a 1M stream (whole process and empty-stream start-up), `load` time, `--fsync` behaviour, and the
list of guarded assumptions.
