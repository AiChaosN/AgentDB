"""Paths, the dataset registry and every knob. Everything outside demo/ is a read-only input.
Other modules read these as `cfg.NAME` at call time, so a test may change them before it builds the runtime."""
import json, os

DEMO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
P = os.environ.get("AGENTDB_ROOT") or os.path.dirname(DEMO)       # project root (ProbeExp/, pilot/)
VAR = os.environ.get("AGENTDB_VAR", os.path.join(DEMO, "var"))          # runtime state: cache, jobs, logs
TXN_DIR = os.environ.get("AGENTDB_TXN_DIR")                             # default: VAR/txn
_E1 = f"{P}/ProbeExp/e1_ingest/published"


def _tpch(sf, dev=False):
    return {"family": "tpch", "dev": dev, "label": f"TPC-H SF{sf}",
            "store_dir": f"{P}/ProbeExp/stores/agent_sf{sf}", "reference_db": f"{P}/pilot/data/sf{sf}/tpch.duckdb",
            "catalog_md": f"{_E1}/CATALOG.md", "store_h": f"{_E1}/store.h", "data_doc": f"{P}/pilot/DATA.md"}


# A dataset is a store built by the storage agent plus the reference database holding the same rows. Templates and
# programs belong to a *family* (same schema); the family's `dev` dataset is the one programs are verified on.
# Adding a dataset is an entry here or in demo/datasets.json ({name: {family, dev, label, store_dir, ...}}).
_B3 = f"{P}/ProbeExp/b3_pumps"


def _pumps(name, dev=False, label=None):
    return {"family": "pumps", "dev": dev, "label": label or f"Pump telemetry {name}",
            "store_dir": f"{_B3}/stores/agent_{name}", "reference_db": f"{_B3}/data/{name}/pumps.duckdb",
            "catalog_md": f"{_B3}/published/CATALOG.md", "store_h": f"{_B3}/published/store.h", "data_doc": f"{_B3}/DATA_PUMPS.md"}


DATASETS = {"tpch_sf1": _tpch(1, dev=True), "tpch_sf10": _tpch(10),
            "pumps_s1": _pumps("s1", dev=True, label="Pump telemetry, 6M readings"),
            "pumps_s10": _pumps("s10", label="Pump telemetry, 60M readings")}
if os.path.exists(f"{DEMO}/datasets.json"):
    DATASETS.update(json.load(open(f"{DEMO}/datasets.json")))

PARAM_DIR = f"{P}/ProbeExp/param"                    # queries/qNN.sql, params.json, agents/qNN/ (agent-written programs)
TASK_MD = f"{P}/ProbeExp/prompts/param_query_task.md"
# A family = one schema: where its built-in templates and recorded programs live and which task text an agent gets.
# `placeholders`: the task text uses {DIR} {CATALOG} {STORE_H} {STORE} {DATA_DOC} {PROGRAM} instead of TPC-H paths.
FAMILIES = {"tpch": {"label": "TPC-H", "param_dir": PARAM_DIR, "task_md": TASK_MD, "placeholders": False},
            "pumps": {"label": "Pump telemetry", "param_dir": f"{_B3}/param",
                      "task_md": f"{P}/ProbeExp/prompts/runtime_query_task.md", "placeholders": True}}
RESULTS_DIR = f"{P}/ProbeExp/results"
GEN_LOGS = {"optimized": f"{P}/ProbeExp/e2_query/agents", "quick": f"{P}/ProbeExp/e2fast/agents",   # <dir>/qNN/timeline.log
            "txn": f"{P}/ProbeExp/e3_txn/agent"}
TXN = {"agent": f"{P}/ProbeExp/e3_txn/agent/txn", "sqlite": f"{P}/ProbeExp/e3_txn/baseline/sqlite_txn",
       "csv_dir": f"{P}/pilot/data/sf1/csv", "gen_stream": f"{P}/ProbeExp/e3_txn/harness/gen_stream.py",
       "lines": 300_000, "seed": 20261121}

THREADS = 32                    # default for queries
VERIFY_SETS = 8                 # random parameter sets per verification, in addition to the default set
VERIFY_THREADS = (1, 32)
PROGRAM_TIMEOUT_S = 120
MAX_ROWS = 200                  # result rows returned to the UI per query

AGENT_BACKEND = os.environ.get("AGENTDB_AGENT", "fake")                  # fake | claude
AGENT_MODEL = os.environ.get("AGENTDB_MODEL", "opus")
AGENT_BUDGET_USD = float(os.environ.get("AGENTDB_BUDGET_USD", "5"))
AGENT_TIMEOUT_S = float(os.environ.get("AGENTDB_TIMEOUT_S", "3600"))     # per stage
CLAUDE_BIN = os.environ.get("AGENTDB_CLAUDE_BIN", "claude")
AGENT_DENY_TOOLS = os.environ.get("AGENTDB_DENY_TOOLS", "WebSearch WebFetch").split()   # tools an agent session does not get
AUTO_OPTIMIZE = os.environ.get("AGENTDB_AUTO_OPTIMIZE", "1") != "0"      # queue the optimize stage after a quick program
FAKE_DELAY_S = {"quick": 5.0, "optimize": 15.0}
WORKERS = 1                     # compile jobs running at the same time


def family_dev(family):
    """The development dataset of a family."""
    return next(n for n, d in DATASETS.items() if d["family"] == family and d.get("dev"))


def store_facts(name):
    """Parse <store>/catalog.txt: per table the rows, size on disk, columns and the facts the loader verified."""
    d = DATASETS[name]
    tables, fmt = {}, {}
    for ln in open(os.path.join(d["store_dir"], "catalog.txt"), encoding="utf-8"):
        w = ln.split()
        if not w or w[0].startswith("#"): continue
        kv = dict(x.split("=", 1) for x in w[1:] if "=" in x)
        if w[0] == "store": fmt = kv
        elif w[0] == "table":
            tdir = os.path.join(d["store_dir"], w[1])
            size = sum(os.path.getsize(os.path.join(tdir, f)) for f in os.listdir(tdir)) if os.path.isdir(tdir) else 0
            tables[w[1]] = {"name": w[1], "rows": int(kv["rows"]), "bytes": size, "columns": [], "facts": {}}
        elif w[0] in ("col", "rowid", "aux"):
            kv = dict(x.split("=", 1) for x in w[3:])
            tables[w[1]]["columns"].append({"name": w[2], "kind": w[0], **{k: kv.get(k) for k in ("sql", "enc", "width", "ndv", "sorted", "ref")}})
        elif w[0] == "fact":
            k, v = w[2].rsplit("=", 1)
            tables[w[1]]["facts"][k] = v
    doc = open(d["catalog_md"], encoding="utf-8").read().split("\n## 2.")[0] if os.path.exists(d["catalog_md"]) else ""
    return {"format": fmt, "tables": list(tables.values()), "bytes": sum(t["bytes"] for t in tables.values()),
            "rows": sum(t["rows"] for t in tables.values()), "catalog_excerpt": doc.strip()}
