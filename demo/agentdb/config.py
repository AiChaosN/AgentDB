"""Paths, the dataset registry and every knob. Everything outside demo/ is a read-only input.
Other modules read these as `cfg.NAME` at call time, so a test may change them before it builds the runtime."""
import datetime, json, os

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
for _extra in (f"{DEMO}/datasets.json", os.environ.get("AGENTDB_DATASETS")):       # more datasets: a file next to the code, or one named by the environment
    if _extra and os.path.exists(_extra): DATASETS.update(json.load(open(_extra)))

PARAM_DIR = f"{P}/ProbeExp/param"                    # queries/qNN.sql, params.json, agents/qNN/ (agent-written programs)
TASK_MD = f"{P}/ProbeExp/prompts/param_query_task.md"
# A family = one schema: where its built-in templates and recorded programs live and which task text an agent gets.
# `placeholders`: the task text uses {DIR} {CATALOG} {STORE_H} {STORE} {DATA_DOC} {PROGRAM} instead of TPC-H paths.
# `foreign_keys` (optional): the schema's foreign keys when the store's metadata does not name them ({table: {col: "parent.key"}}).
FAMILIES = {"tpch": {"label": "TPC-H", "param_dir": PARAM_DIR, "task_md": TASK_MD, "placeholders": False,
                     "store_notes": "li_offsets and ps_offsets are offset arrays into the child table (the lineitems of an order, the "
                                    "suppliers of a part, are contiguous). Date spreads bound the distance between two date columns, "
                                    "so a filter on one bounds the other."},
            "pumps": {"label": "Pump telemetry", "param_dir": f"{_B3}/param",
                      "task_md": f"{P}/ProbeExp/prompts/runtime_query_task.md", "placeholders": True,
                      "foreign_keys": {"pump": {"p_site": "site.s_id"}, "reading": {"r_pump": "pump.p_id"}, "service": {"v_pump": "pump.p_id"}},
                      "store_notes": "Every field of a column line in meta.txt (min, max, distinct count, sorted, strict, unique, dense, "
                                     "string lengths, ASCII) was verified on the data while loading and describes this store only. "
                                     "A dense key is stored as a sequence without a data file. The foreign keys are the schema's "
                                     "(DATA_PUMPS.md); what the join costs follows from the recorded facts of the parent key."}}
RESULTS_DIR = f"{P}/ProbeExp/results"
GEN_LOGS = {"optimized": f"{P}/ProbeExp/e2_query/agents", "quick": f"{P}/ProbeExp/e2fast/agents",   # <dir>/qNN/timeline.log
            "txn": f"{P}/ProbeExp/e3_txn/agent"}
TXN = {"agent": f"{P}/ProbeExp/e3_txn/agent/txn", "sqlite": f"{P}/ProbeExp/e3_txn/baseline/sqlite_txn",
       "csv_dir": f"{P}/pilot/data/sf1/csv", "gen_stream": f"{P}/ProbeExp/e3_txn/harness/gen_stream.py",
       "lines": 300_000, "seed": 20261121}
# Power cut: the engine runs with --fsync under an LD_PRELOAD shim that ends it right after the N-th sync of its log and
# keeps what was synced. Small inputs (a slice of TPC-H SF1) so that one cut takes a few seconds; scratch in memory.
POWERCUT = {"shim": f"{P}/ProbeExp/bench/powerloss.so", "customers": 15_000, "orders_head": 60_000, "lines": 3_000,
            "continue_lines": 300, "page": 4096, "sector": 512}
SCRATCH = os.environ.get("AGENTDB_SCRATCH")                             # default: /dev/shm/agentdb_demo_<port>
# Data change: an agent-written program applies a change batch to a copy of the store (interface: prompts/maint_task.md).
MAINT = {"apply": f"{P}/ProbeExp/maint/agent/apply", "generation_log": f"{P}/ProbeExp/maint/agent",
         "datasets": ("tpch_sf1",),                                     # the datasets that can take a batch
         "routine_orders": 1500, "late_days": 200, "late_order_date": "1994-10-16", "late_items": 4,
         "sync": os.environ.get("AGENTDB_APPLY_SYNC", "0") == "1",      # fsync what apply wrote (slow on a hard disk)
         "keep": 2}                                                     # versions kept on disk besides version 0
RECORDED_DIR = os.path.join(DEMO, "recorded")       # recorded agent sessions (<name>/session.json + programs): replay mode
MACHINE_USD_PER_HOUR = 2.0                          # default price of the machine that runs the queries (UI: editable)

THREADS = 32                    # default for queries
VERIFY_SETS = 8                 # random parameter sets per verification, in addition to the default set
VERIFY_THREADS = (1, 32)
PROGRAM_TIMEOUT_S = 120
MAX_ROWS = 200                  # result rows returned to the UI per query

AGENT_BACKEND = os.environ.get("AGENTDB_AGENT", "fake")                  # fake (= replay of recorded sessions) | claude | mini
AGENT_MODEL = os.environ.get("AGENTDB_MODEL", "opus")
AGENT_BUDGET_USD = float(os.environ.get("AGENTDB_BUDGET_USD", "5"))
AGENT_TIMEOUT_S = float(os.environ.get("AGENTDB_TIMEOUT_S", "3600"))     # per stage
CLAUDE_BIN = os.environ.get("AGENTDB_CLAUDE_BIN", "claude")
AGENT_DENY_TOOLS = os.environ.get("AGENTDB_DENY_TOOLS", "WebSearch WebFetch").split()   # tools an agent session does not get
# backend `mini`: the open-source harness mini-SWE-agent (ProbeExp/openagent/run_mini.py, its own venv) with a model by API
MINI_PY = os.environ.get("AGENTDB_MINI_PY", f"{P}/ProbeExp/openagent/.venv/bin/python")
MINI_RUN = os.environ.get("AGENTDB_MINI_RUN", f"{P}/ProbeExp/openagent/run_mini.py")
MINI_MODEL = os.environ.get("AGENTDB_MINI_MODEL", "anthropic/claude-opus-5-5")
MINI_DRY = os.environ.get("AGENTDB_MINI_DRY", "") == "1"                 # scripted model, no API call (plumbing test)
AUTO_OPTIMIZE = os.environ.get("AGENTDB_AUTO_OPTIMIZE", "1") != "0"      # queue the optimize stage after a quick program
FAKE_DELAY_S = {"quick": 5.0, "optimize": 15.0}       # replay mode: how long a replayed stage takes ...
REPLAY_SPEED = float(os.environ.get("AGENTDB_REPLAY_SPEED", "0"))   # ... unless this is > 0: recorded time / speed (1 = real time)
WORKERS = 1                     # compile jobs running at the same time
# Admission: when a template gets a program. `ski` = once the time a program would have saved on the template's runs so
# far, at the speed-up of earlier generations, is worth ADMISSION_THETA x the expected cost of generating it (theta 1 is
# the ski-rental break-even: the total is at most 2 - 1/speedup times what the best choice made with hindsight costs);
# `always` = at the template's first execution.
ADMISSION = os.environ.get("AGENTDB_ADMISSION", "ski")
ADMISSION_THETA = float(os.environ.get("AGENTDB_ADMISSION_THETA", "1"))
# Production check: every RACE_EVERY-th execution of a template that has a program runs both sides and compares answers
# and times; the side that was faster in the last RACE_WINDOW comparisons on that data set answers (0 = no sampling).
RACE_EVERY = int(os.environ.get("AGENTDB_RACE_EVERY", "20"))
RACE_WINDOW = int(os.environ.get("AGENTDB_RACE_WINDOW", "5"))


def generation_estimate():
    """What a generation is expected to cost, per stage: the medians of the recorded generations on the unseen pump
    workload (ProbeExp/results/summary_r6.json), or round defaults when that file is missing."""
    out = {"quick": {"usd": 1.14, "seconds": 278.0, "speedup": 2.2}, "optimize": {"usd": 3.85, "seconds": 1095.0, "speedup": 1.8},
           "source": "defaults", "recorded": None}
    try:
        s = json.load(open(os.path.join(RESULTS_DIR, "summary_r6.json")))
        g, p = s["harness"]["cc"]["gen"], sorted(s["pumps"].values(), key=lambda v: v["opt_usd"])
        geo = s["harness"]["cc"]["geo"]; first, opt = geo["first@32"]["median"], geo["opt@32"]["median"]
        # speedup: what the stage is expected to gain over whatever answers before it (the engine; the first program)
        # kept to four places: the threshold usd / (1 - 1/speedup) is then the paper's (rounding to cents first moved it by a cent)
        out["quick"] = {"usd": round(g["quick_usd"][1], 4), "seconds": round(g["quick_s"][1]), "speedup": round(first, 4)}
        out["optimize"] = {"usd": round(p[len(p) // 2]["opt_usd"], 4), "seconds": round(sorted(v["opt_s"] for v in p)[len(p) // 2]),
                           "speedup": round(opt / first, 4)}
        out["source"] = f"median of {g['quick_runs']} first and {g['opt_runs']} optimizing stages on the pump workload"
        out["recorded"] = os.path.getmtime(os.path.join(RESULTS_DIR, "summary_r6.json"))
    except (OSError, ValueError, KeyError, IndexError, TypeError): pass
    return out


def family_dev(family):
    """The development dataset of a family."""
    return next(n for n, d in DATASETS.items() if d["family"] == family and d.get("dev"))


META_FILES = ("catalog.txt", "meta.txt")       # TPC-H store (format adb1) / pump store (format agentdb-pumps 1)


def dataset_status(name):
    """-> (available, reason). A dataset whose store or reference database is missing or unreadable is listed as
    unavailable and never opened; everything else keeps working."""
    d = DATASETS[name]
    try:
        if not os.path.isdir(d["store_dir"]): return False, "the store directory does not exist"
        if not os.access(d["store_dir"], os.R_OK | os.X_OK): return False, "the store directory is not readable"
        if not any(os.access(os.path.join(d["store_dir"], f), os.R_OK) for f in META_FILES):
            return False, "the store has no readable catalog.txt or meta.txt"
        if not os.path.isfile(d["reference_db"]): return False, "the reference database does not exist or is not reachable"
        if not os.access(d["reference_db"], os.R_OK): return False, "the reference database is not readable"
    except OSError as e:
        return False, str(e)
    return True, ""


def _dir_bytes(path):
    try: return sum(os.path.getsize(os.path.join(path, f)) for f in os.listdir(path))
    except OSError: return 0


def _days(n):
    return (datetime.date(1970, 1, 1) + datetime.timedelta(days=int(n))).isoformat()


def _catalog_tables(store_dir):
    """<store>/catalog.txt (TPC-H store): `table`, `col|rowid|aux` and `fact` lines -> (format, tables)."""
    tables, fmt = {}, {}
    for ln in open(os.path.join(store_dir, "catalog.txt"), encoding="utf-8"):
        w = ln.split()
        if not w or w[0].startswith("#"): continue
        kv = dict(x.split("=", 1) for x in w[1:] if "=" in x)
        if w[0] == "store": fmt = kv
        elif w[0] == "table":
            tables[w[1]] = {"name": w[1], "rows": int(kv["rows"]), "bytes": _dir_bytes(os.path.join(store_dir, w[1])), "columns": [], "facts": {}}
        elif w[0] in ("col", "rowid", "aux"):
            kv = dict(x.split("=", 1) for x in w[3:])
            tables[w[1]]["columns"].append({"name": w[2], "kind": w[0], **kv})
        elif w[0] == "fact":
            k, v = w[2].rsplit("=", 1)
            tables[w[1]]["facts"][k] = v
    for t in tables.values():
        f, fk, other = t["facts"], [], []
        for k, v in f.items():
            if k.startswith("fk_valid."): fk.append(f"{k[9:]} {'valid' if v == '1' else 'NOT valid'} → {f.get('fk_rowid.' + k[9:], '?')}")
            elif k.startswith("spread."): other.append(f"{k[7:].replace('-', ' − ')} ∈ [{v.replace(',', ', ')}] days")
            elif not k.startswith(("fk_rowid.", "order", "pk", "exceptions")): other.append(k if v == "1" else f"{k} = {v}")
        if "exceptions" in f: other.append("every value canonical" if f["exceptions"] == "0" else f"{f['exceptions']} non-canonical values")
        t["view"] = {"order": (f["order"].replace(",", ", ") + (" (reordered by the loader)" if f.get("order_created") == "1" else " (as loaded)")) if f.get("order") else "–",
                     "key": (f"{f['pk'].replace(',', ', ')}: {'unique' if f.get('pk_unique') == '1' else 'not unique'}, "
                             + (f"dense (row = key − {f.get('pk_base')})" if f.get("pk_dense") == "1" else "not dense")) if f.get("pk") else "–",
                     "fks": fk, "other": other}
    return {"format": fmt.get("format", "?"), "block_rows": int(fmt.get("block_rows", 0) or 0)}, list(tables.values())


def _meta_tables(store_dir, family):
    """<store>/meta.txt (pump store, CATALOG.md §2 and §6): one `table` line followed by its `col` lines. Every field of
    a `col` line other than the physical layout is a fact the loader verified on the data."""
    tables, fmt, cur = [], "?", None
    for ln in open(os.path.join(store_dir, "meta.txt"), encoding="utf-8"):
        w = ln.split()
        if not w or w[0].startswith("#"): continue
        kv = dict(x.split("=", 1) for x in w[1:] if "=" in x)
        if w[0] == "format": fmt = " ".join(w[1:])
        elif w[0] == "table":
            cur = {"name": kv["name"], "rows": int(kv["rows"]), "bytes": _dir_bytes(os.path.join(store_dir, kv["name"])), "columns": [],
                   "facts": {k: v for k, v in kv.items() if k in ("sort_key", "input_in_key_order", "block_rows", "nblocks")}}
            tables.append(cur)
        elif w[0] == "col" and cur is not None:
            cur["columns"].append({"kind": "col", **kv})
            for k, v in kv.items():
                if k not in ("name", "type", "kind", "enc", "width", "off_width", "base", "exc"): cur["facts"][f"{kv['name']}.{k}"] = v
    by_name, fks = {t["name"]: t for t in tables}, FAMILIES.get(family, {}).get("foreign_keys", {})
    for t in tables:
        f, cols = t["facts"], {c["name"]: c for c in t["columns"]}
        key = next((c for c in t["columns"] if c.get("dense") == "1"), None) or next((c for c in t["columns"] if c.get("unique") == "1" and c.get("kind") != "string"), None)
        fk, other = [], []
        for col, target in fks.get(t["name"], {}).items():           # the schema's foreign keys, read against the recorded facts
            pt, pc = target.split(".")
            parent = by_name.get(pt); pkey = next((c for c in parent["columns"] if c["name"] == pc), None) if parent else None
            c = cols.get(col)
            if not (c and pkey): continue
            how = "parent key dense: the join is an array index" if pkey.get("dense") == "1" else "parent key not dense: the join needs a lookup"
            cover = f"{int(c['ndv']):,} of {parent['rows']:,} {pt} rows referenced" if c.get("ndv", "-1") != "-1" else "coverage not computed"
            fk.append(f"{col} → {pt}: {how}; {cover}")
        for c in t["columns"]:
            n, bits = c["name"], []
            if c.get("sorted") == "1" and c is not key: bits.append("sorted")
            if c.get("kind") == "date" and "min" in c: bits.append(f"{_days(c['min'])} … {_days(c['max'])}")
            if c.get("enc") == "dict": bits.append(f"dictionary of {int(c['dict_size']):,}")
            if c.get("enc") == "char1": bits.append(f"{c.get('ndv')} distinct bytes")
            if c.get("kind") == "string" and c.get("ascii") == "0": bits.append("not ASCII")
            if c.get("kind") == "string" and c.get("unique") == "1": bits.append("unique")
            if bits: other.append(f"{n}: {', '.join(bits)}")
        narrow = sum(1 for c in t["columns"] if c.get("width") in ("1", "2"))
        other.append(f"{narrow} of {len(t['columns'])} columns stored in 1 or 2 bytes per row; zone maps per block on numeric columns")
        t["view"] = {"order": (f.get("sort_key", "–").replace(",", ", ") + " (sorted by the loader)"),
                     "key": (f"{key['name']}: unique, " + (f"dense (row = key − {key.get('base')}), no data file" if key.get("dense") == "1" else "not dense")) if key else "–",
                     "fks": fk, "other": other}
    block = int(tables[0]["facts"].get("block_rows", 0)) if tables else 0
    return {"format": fmt, "block_rows": block}, tables


def store_facts(name, store_dir=None):
    """Per table: rows, size on disk, columns and the facts the loader verified and recorded, from <store>/catalog.txt
    (TPC-H store) or <store>/meta.txt (pump store). `view` holds the same facts as readable text for the UI.
    `recorded` is the time the metadata file was written, i.e. when the loader verified the facts."""
    d = DATASETS[name]
    store_dir = store_dir or d["store_dir"]
    meta = next((f for f in META_FILES if os.path.isfile(os.path.join(store_dir, f))), None)
    if meta is None: raise OSError(f"no catalog.txt or meta.txt in {store_dir}")
    fmt, tables = _catalog_tables(store_dir) if meta == "catalog.txt" else _meta_tables(store_dir, d["family"])
    try: doc = open(d["catalog_md"], encoding="utf-8").read().split("\n## 2.")[0].strip()
    except OSError: doc = ""
    return {**fmt, "meta_file": meta, "recorded": os.path.getmtime(os.path.join(store_dir, meta)), "tables": tables,
            "bytes": sum(t["bytes"] for t in tables), "rows": sum(t["rows"] for t in tables),
            "n_facts": sum(len(t["facts"]) for t in tables), "n_columns": sum(len(t["columns"]) for t in tables),
            "notes": FAMILIES.get(d["family"], {}).get("store_notes", ""), "catalog_excerpt": doc}


def catalog_entries(store_dir):
    """catalog.txt as an ordered {key: value}: one entry per recorded fact and per statistic of a column, so that two
    versions of a store can be compared.  key = (kind, table, name) with kind `fact` or `stat`."""
    out = {}
    for ln in open(os.path.join(store_dir, "catalog.txt"), encoding="utf-8"):
        w = ln.split()
        if not w or w[0].startswith("#"): continue
        if w[0] == "table":
            for x in w[2:]:
                if x.startswith("rows="): out[("stat", w[1], "rows")] = x[5:]
        elif w[0] in ("col", "rowid", "aux"):
            for x in w[3:]:
                k, _, v = x.partition("=")
                if k not in ("sql", "decl", "ref", "fk", "scale", "zone", "n"): out[("stat", w[1], f"{w[2]} {k}")] = v
        elif w[0] == "fact":
            k, v = w[2].rsplit("=", 1)
            out[("fact", w[1], k)] = v
    return out
