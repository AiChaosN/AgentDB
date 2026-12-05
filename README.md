# AgentDB

Code, data generators and result files of the paper *AgentDB: When Should a Database Write Its Own Code?*
AgentDB answers every SQL template with DuckDB, decides from the cost observed so far when a coding agent should
write a C++ program for a template, validates that program against DuckDB and falls back to DuckDB when the program
refuses, crashes or turns out slower.

## What is where

| path | content |
|---|---|
| `demo/agentdb/` | the runtime: admission rule, agent sessions, validation, executor with sampled comparison, data versions, HTTP API |
| `demo/ui/`, `demo/run.sh`, `demo/selftest.py` | the demonstration interface, its start script and an end-to-end test |
| `demo/recorded/` | agent sessions recorded through the runtime (TPC-H Q3 and Q12, pump templates U1 to U5) with the programs they produced; replay mode uses them |
| `ProbeExp/prompts/` | the tasks given to the agents |
| `pilot/DATA.md`, `ProbeExp/b3_pumps/DATA_PUMPS.md`, `ProbeExp/e3_txn/TXN_SPEC.md` | the data contracts and the transaction specification given to the agents |
| `ProbeExp/e1_ingest/` | the storage agent's output for TPC-H: loader, reader, catalog |
| `ProbeExp/param/`, `ProbeExp/param_m2/` | the five TPC-H templates and the programs written for them by two models |
| `ProbeExp/e2_query/`, `ProbeExp/e2fast/` | earlier TPC-H programs with constants compiled in |
| `ProbeExp/b3_pumps/` | pump telemetry: generator `gen.py`, templates, the storage agent's output, and the generation runs of the runtime (`p3_runs`: Claude Code, `p3o_runs`: mini-SWE-agent, with trajectories) |
| `ProbeExp/adv/`, `ProbeExp/pathlog/` | stores built to break recorded facts, and the logging of the path each fact decision takes |
| `ProbeExp/maint/` | updates: the agent-written `apply`, the batch generator and the checks |
| `ProbeExp/e3_txn/` | the transaction engine, the SQLite baseline and the test harness |
| `ProbeExp/redset/` | the analysis of the Redset query log |
| `ProbeExp/b4_hits/` | a further workload (web analytics hits) that the paper does not report |
| `ProbeExp/bench/` | the measurement scripts; each states its usage at the top |
| `ProbeExp/results/` | their outputs. `bench/summary_r6.py` computes every number of the paper from them into `results/summary_r6.json` |

## Data

No data set is stored here. They are generated or downloaded:

| data | how to get it |
|---|---|
| TPC-H | `python3 pilot/bench/gen_data.py <sf> pilot/data/sf<sf>` (DuckDB's dbgen; the paper uses scale factors 1 and 10) |
| pump telemetry | `python3 ProbeExp/b3_pumps/gen.py <scale> ProbeExp/b3_pumps/data/s<scale>` (deterministic; scales 1 and 10) |
| update batches | `python3 ProbeExp/maint/make_batch.py <dataset_dir> <fraction> <seed> <out_dir>` |
| stores with broken facts | `python3 ProbeExp/adv/gen_adv.py` |
| Redset | `serverless_full.parquet` and `provisioned_full.parquet` from <https://github.com/amazon-science/redset> (CC BY-NC 4.0) into `ProbeExp/redset/data/` |
| web analytics hits | 11 partitions `hits_N.parquet` of ClickBench (<https://github.com/ClickHouse/ClickBench>) into `ProbeExp/b4_hits/data/parquet/`, then `python3 ProbeExp/b4_hits/gen.py` |

A store is built from the text files by a storage agent's loader, for example

```
sh ProbeExp/e1_ingest/agent/build.sh
ProbeExp/e1_ingest/agent/load pilot/data/sf1/csv ProbeExp/stores/agent_sf1 32
```

and in the same way with `ProbeExp/b3_pumps/e1_agent` into `ProbeExp/b3_pumps/stores/agent_s1`.

## Running

Python 3 with the `duckdb` module (the paper measures against DuckDB 2.0.1) and g++ with C++17. Compiled binaries
are not stored; every program directory has a `build.sh`.

```
demo/run.sh --agent replay        # the demonstration, replaying the recorded sessions; no network
python3 demo/selftest.py          # end-to-end test of the runtime
```

Live generation (`--agent claude` or `--agent mini`) starts agent sessions and needs Claude Code or mini-SWE-agent
with an API key. Absolute paths of the machine the experiments ran on appear as `/path/to/AgentDB` and
`/tmp/scratch` in logs, prompts and result files.
