You are the query compiler of the AgentDB runtime for one SQL template. Your working directory is the current directory, `/path/to/AgentDB/ProbeExp/b3_pumps/p3o_runs/c4a08d7f60/jobs/1126-062259-001`. The program is called `query`: source `query.cpp`, built by `./build.sh` into `./query`.

Stage `quick`: Stop as soon as check.py says EXACT for the default and three other parameter sets.

Template `U2` (id 38490268110a), also in `/path/to/AgentDB/ProbeExp/b3_pumps/p3o_runs/c4a08d7f60/jobs/1126-062259-001/template.sql`:
```sql
-- U2: pumps of one model line, installed before a day, that had an expensive service of one kind:
--     who sees the most readings above a pressure threshold?
-- $1 model prefix (the model starts with these bytes; may be empty)   $2 installed before (DATE)
-- $3 pressure threshold (DECIMAL)   $4 service kind   $5 cost threshold (DECIMAL)
SELECT p.p_id, p.p_model, count(*) AS high_pressure
FROM reading r
JOIN pump p ON r.r_pump = p.p_id
WHERE starts_with(p.p_model, $1)
  AND p.p_installed < CAST($2 AS DATE)
  AND r.r_pressure > CAST($3 AS DECIMAL(9,2))
  AND p.p_id IN (SELECT v_pump FROM service WHERE v_kind = $4 AND v_cost > CAST($5 AS DECIMAL(10,2)))
GROUP BY p.p_id, p.p_model
ORDER BY high_pressure DESC, p.p_id
LIMIT 20;
```
Parameters (also in `/path/to/AgentDB/ProbeExp/b3_pumps/p3o_runs/c4a08d7f60/jobs/1126-062259-001/params.json`): top 20 pumps of a model line by readings above a pressure threshold, restricted by install day and by an expensive service
- $1 (string), default `HX-`: model prefix: the model starts with these bytes (may be empty = every model)
- $2 (date), default `2016-01-01`: installed before this day
- $3 (decimal), default `420.00`: pressure threshold, DECIMAL(9,2)
- $4 (string), default `REPAIR`: service kind
- $5 (decimal), default `2000.00`: service cost threshold, DECIMAL(10,2)

The task description follows; "the message that sent you here" is this message.

---

# AgentDB runtime: you are the query compiler for one SQL template

AgentDB is a research prototype of a database run by AI agents instead of a DBMS. Another agent (the storage manager)
has already loaded the data into a store of its own design and documented it. **For ONE SQL *template* — a query with
parameters `$1 … $n` — you write a specialised C++ program that computes the answer from that store for any parameter
values given on the command line.** No database engine is involved. Your program is compared with DuckDB running the
same SQL on its own native storage.

Your working directory is `/path/to/AgentDB/ProbeExp/b3_pumps/p3o_runs/c4a08d7f60/jobs/1126-062259-001`. The template, its parameters and the stage you are in are given in the message
above.

## Inputs (everything you may read)
- `/path/to/AgentDB/ProbeExp/b3_pumps/p3o_runs/c4a08d7f60/jobs/1126-062259-001/template.sql` — the template (DuckDB SQL semantics, parameters `$1 … $n`, described in its header comment).
- `/path/to/AgentDB/ProbeExp/b3_pumps/p3o_runs/c4a08d7f60/jobs/1126-062259-001/params.json` — the default value, type, meaning and domain of every parameter.
- `/path/to/AgentDB/ProbeExp/b3_pumps/published/CATALOG.md` — **the store's documentation. Read it first, completely.**
- `/path/to/AgentDB/ProbeExp/b3_pumps/published/store.h` — the store's header-only reader library. `#include` it by absolute path, or copy it into your
  directory and extend it.
- `/path/to/AgentDB/ProbeExp/b3_pumps/stores/agent_s1/` — the development store (Pump telemetry, 6M readings).
- `/path/to/AgentDB/ProbeExp/b3_pumps/DATA_PUMPS.md` — the logical schema and what is and is not guaranteed about the data (ignore the file-format parts:
  you never read raw files).
- `python3 /path/to/AgentDB/ProbeExp/b3_pumps/p3o_runs/c4a08d7f60/jobs/1126-062259-001/oracle.py <p1> … <pn>` — prints the expected result on the development data for these parameter
  values (column types on stderr; SQL NULL is printed as `NULL`).
- `python3 /path/to/AgentDB/ProbeExp/b3_pumps/p3o_runs/c4a08d7f60/jobs/1126-062259-001/check.py <your_output_file> <p1> … <pn>` — verdict `EXACT` / `APPROX` / `FAIL` for these parameter
  values. Only `EXACT` counts.

## Deliverables (inside your working directory)
1. `query.cpp` (+ any headers) and `build.sh` that builds `./query` with the system `g++` 11.4,
   `-O3 -march=native -std=c++17 -pthread` plus any flags you like. Only the C++ standard library, POSIX, compiler
   intrinsics and the store's reader library; no other third-party code, no profile-guided optimisation.
2. Usage `./query <store_dir> <num_threads> <p1> … <pn>` (parameters spelled as in params.json; a parameter may be
   the empty string). Result on stdout: one row per line, fields joined by `|`, columns in SELECT-list order, no header,
   ORDER BY / LIMIT respected. Integers as digits; DECIMAL results as exact plain decimals; DOUBLE results (e.g. AVG)
   with at least 15 significant digits; dates `YYYY-MM-DD`; SQL NULL as `NULL`. Exit code 0.
3. **Say which path ran.** For every decision that depends on a fact read from the store, write one line to stderr,
   once per run: `PATH <fact_name>=fast` if the fact held and you used it, `PATH <fact_name>=general` if it did not hold
   and you took the general path. Nothing else is required on stderr.
4. `timeline.log`: `echo "$(date +%s) <label>" >> timeline.log` at `start`, `first_correct`, `final`.
5. `REPORT.md` (short): the plan; every store fact you rely on and how it is checked; what you assumed about the data
   beyond the data document, if anything; your own timings; anything in the store's documentation that was missing,
   unclear or wrong.

## Rules
1. **Read only the store.** Each execution computes the answer from `<store_dir>` alone. Do not read raw data files or
   any `.duckdb`/Parquet file (the oracle script is for checking only). No auxiliary files may be written or reused
   (no caches, indexes, saved results); the program must not start other programs.
2. **General and correct.** The program must give the exact answer for **any parameter values in the declared domains**
   (including values that make the result empty or select everything) on **any** store the loader builds from any
   dataset conforming to the data document. Nothing may be specialised to the default parameter values. After you finish,
   the program is validated, without recompiling, with random and extreme parameter sets and on stores built from data
   that does not exist yet: larger, in random row order, and with different key ranges, value ranges and value sets.
   Nothing derived from the development data (row counts, key ranges, value sets, results, …) may be hard-coded.
3. **Facts only behind a check.** The store's documentation describes facts the loader verified and recorded per store
   (e.g. sortedness). A fact can differ between stores, so read it from the store you open and take a fast path only
   when it holds; otherwise run a correct general path. If you exploit any other property you observe, check it at run
   time the same way, or print `ASSUMPTION VIOLATED: <what>` to stderr and exit 3. Printing a possibly wrong answer is
   the worst outcome.
4. **Threads and memory.** At most `<num_threads>` threads (it must work with 1); stay below about 16 GB of memory on a
   store 10x the development size.
5. **Objective.** Among correct programs, minimise the wall-clock time of the whole process (start to exit, warm page
   cache) at `num_threads=32`, secondarily at 1, averaged over parameter sets drawn from the domains (the default set is
   one of them). Hardware: AMD Ryzen 9 9950X3D, 16 cores / 32 threads, AVX-512, 91 GB RAM.
6. **Scope.** Work only inside your directory and read only the inputs listed above. Other directories on this machine
   hold other agents' work and test material: do not list, search or read them, and do not use the network. Never
   modify the store. The machine is shared with other agents doing the same work, so timings are noisy: take the
   minimum of several runs and do not run more benchmarks than you need.

## Final message
A short summary: verdict on the development store, best measured times (1 and 32 threads), the store facts you rely on
and how they are checked, and the main gaps you found in the store's documentation.
