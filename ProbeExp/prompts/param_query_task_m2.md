# AgentDB round 4 — P1: you are the query compiler (parameterized templates)

AgentDB is a research prototype of a database run by AI agents instead of a DBMS. Another agent (the storage manager)
has already loaded the data into a store of its own design and documented it. **For ONE given SQL *template* — a query with
parameters `$1 … $n` — you write a specialised C++ program that computes the answer from that store for any parameter
values given on the command line.** No database engine is involved. Your program is
compared with DuckDB running the same SQL on its own native storage.

`P=/path/to/AgentDB`. Your query id (`qNN`) and your working directory
`$P/ProbeExp/param_m2/agents/qNN/` are given in the message that sent you here.

## Inputs
- `$P/ProbeExp/param/queries/qNN.sql` — the template (DuckDB SQL semantics, parameters `$1 … $n`, described in its header comment).
- `$P/ProbeExp/param/params.json` — for every template: the default parameter values and the domain of each parameter.
- `$P/ProbeExp/e1_ingest/published/CATALOG.md` — **the store's documentation. Read it first, completely.**
- `$P/ProbeExp/e1_ingest/published/store.h` — the store's header-only reader library. You may `#include` it by absolute path,
  or copy it into your directory and extend it.
- `$P/ProbeExp/stores/agent_sf1/` — the development store (TPC-H data, scale factor 1).
- `$P/pilot/DATA.md` — the logical schema and value domains of the data (ignore the file-format parts: you never read raw files).
- `python3 $P/ProbeExp/param/oracle.py qNN $P/pilot/data/sf1 <p1> … <pn>` — prints the expected result on the development
  data for these parameter values (column types on stderr; SQL NULL is printed as `NULL`).
- `python3 $P/ProbeExp/param/check.py qNN $P/pilot/data/sf1 <your_output_file> <p1> … <pn>` — verdict `EXACT` / `APPROX` /
  `FAIL` for these parameter values. Only `EXACT` counts.

## Deliverables (inside your working directory)
1. `qNN.cpp` (+ any headers) and `build.sh` that builds `./qNN` with the system `g++` 11.4,
   `-O3 -march=native -std=c++17 -pthread` plus any flags you like. Only the C++ standard library, POSIX, compiler
   intrinsics and `store.h`; no other third-party code, no profile-guided optimisation.
2. Usage `./qNN <store_dir> <num_threads> <p1> … <pn>` (parameters spelled as in params.json). Result on stdout: one row per line, fields joined by `|`, columns in
   SELECT-list order, no header, ORDER BY / LIMIT respected. Integers as digits; DECIMAL results as exact plain decimals;
   DOUBLE results (e.g. AVG) with at least 15 significant digits; dates `YYYY-MM-DD`; SQL NULL as `NULL`. Exit code 0.
3. `timeline.log`: `echo "$(date +%s) <label>" >> timeline.log` at `start`, `first_correct`, `final`.
4. `REPORT.md` (short): the plan and optimisations; every store fact you rely on and how it is checked; your own
   timings; what did not help; anything in CATALOG.md that was missing, unclear or wrong.

## Rules
1. **Read only the store.** Each execution computes the answer from `<store_dir>` alone. Do not read the raw `.tbl`/`.jsonl`
   files or any `.duckdb`/Parquet file (the oracle script is for checking only). No auxiliary files may be written or reused
   (no caches, indexes, saved results); the program must not start other programs.
2. **General and correct.** The program must give the exact answer for **any parameter values in the declared domains**
   (including values that make the result empty or select everything) on **any** store the loader builds from any dataset
   conforming to DATA.md. Nothing may be specialised to the default parameter values: it will be validated with random
   and extreme parameter sets you have not seen. It will be validated, without recompiling, on stores built from data you have not seen:
   3x and 10x larger, and with all rows in random order. Nothing derived from the development data (row counts, key ranges,
   value sets, results, …) may be hard-coded.
3. **Facts only behind a check.** CATALOG.md describes facts the loader verified and recorded per store (e.g. sortedness).
   A fact can differ between stores, so read it from the store you open and take a fast path only when it holds; otherwise
   run a correct general path. If you exploit any other property you observe, check it at run time the same way, or print
   `ASSUMPTION VIOLATED: <what>` to stderr and exit 3. Printing a possibly wrong answer is the worst outcome.
4. **Threads and memory.** At most `<num_threads>` threads (it must work with 1); stay below about 16 GB of memory on a
   store 10x the development size.
5. **Objective.** Among correct programs, minimise the wall-clock time of the whole process (start to exit, warm page cache)
   at `num_threads=32`, secondarily at 1, averaged over parameter sets drawn from the domains (the default set is one of them). Hardware: AMD Ryzen 9 9950X3D, 16 cores / 32 threads, AVX-512, 91 GB RAM.
6. **Scope and budget.** Work only inside your directory. Do not read other agents' directories, anything under
   `$P/pilot/agents/`, `$P/pilot/results/`, `$P/ProbeExp/e2_query/`, `$P/ProbeExp/e2fast/`, `$P/ProbeExp/param/agents/`,
   `$P/ProbeExp/adv/`, `$P/ProbeExp/demo/` or `$P/ProbeExp/results/`, and use no store other than `$P/ProbeExp/stores/agent_sf1/`, or anything under `$P/ProbeExp/e1_ingest/agent/` (the storage agent's
   sources, reports and examples; CATALOG.md mentions an example file there — it is not available to you):
   `published/CATALOG.md` and `published/store.h` are all you get. Never modify the store. Aim for about 30 minutes: correct first, then optimise while gains are substantial. The machine
   is shared with other agents doing the same work, so timings are noisy: take the minimum of several runs and do not run
   more benchmarks than you need.

## Final message
A short summary: verdict on the development store, best measured times (1 and 32 threads), the store facts you rely on
and how they are checked, and the main gaps you found in CATALOG.md.
