"""Query execution: cached verified program if there is one, the reference engine (DuckDB) otherwise or on refusal."""
import datetime, json, os, random, threading, time
import duckdb
from . import config as cfg
from .templates import random_params
from .verifier import compare, parse_paths, run_program


def fmt(v):                                    # canonical text of a value, as ProbeExp/param/oracle.py prints it
    if v is None: return "NULL"
    if isinstance(v, float): return repr(v)
    if isinstance(v, (datetime.date, datetime.datetime)): return v.isoformat()
    return str(v)


class Reference:
    """DuckDB on its own native storage, read-only, in-process. One connection per dataset; queries on a dataset run
    one at a time so that `threads` (an instance-wide setting) and the measured time mean what they say."""
    def __init__(self):
        self.cons, self.guard = {}, threading.Lock()

    def _con(self, dataset):
        with self.guard:
            if dataset not in self.cons:
                con = duckdb.connect(cfg.DATASETS[dataset]["reference_db"], read_only=True)
                con.execute("SET enable_external_access=false")      # templates come from the UI: no file access
                self.cons[dataset] = {"con": con, "lock": threading.Lock(), "threads": None}
            return self.cons[dataset]

    def check(self, sql, dataset):
        st = self._con(dataset)["con"].extract_statements(sql)
        if len(st) != 1 or st[0].type != duckdb.StatementType.SELECT:
            raise ValueError("a template must be exactly one SELECT statement")

    def run(self, t, params, dataset, threads=None):
        """-> (rows as lists of strings, seconds). Sets t.columns / t.types."""
        c, threads = self._con(dataset), int(threads or cfg.THREADS)
        args = [int(v) if p["type"] == "int" else v for p, v in zip(t.params, params)]
        with c["lock"]:
            if c["threads"] != threads:
                c["con"].execute(f"SET threads={threads}"); c["threads"] = threads
            t0 = time.perf_counter()
            cur = c["con"].execute(t.sql, args)
            rows = cur.fetchall()
            dt = time.perf_counter() - t0
            t.columns, t.types = [d[0] for d in cur.description], [str(d[1]) for d in cur.description]
        return [[fmt(v) for v in r] for r in rows], dt


class Executor:
    def __init__(self, templates, cache, reference, agents):
        self.templates, self.cache, self.reference, self.agents = templates, cache, reference, agents
        self.log, self.lock = {}, threading.Lock()                 # template id -> executions, oldest first
        self.counters = {k: 0 for k in ("queries", "reference", "quick", "optimized", "guard_fallback", "program_error",
                                        "races", "mismatches")}
        os.makedirs(cfg.VAR, exist_ok=True)
        self.file = open(os.path.join(cfg.VAR, "executions.jsonl"), "a", encoding="utf-8")

    def execute(self, template_id, params=None, dataset=None, threads=None, race=False, rand=False):
        t = self.templates.get(template_id)
        dataset = dataset or cfg.family_dev(t.family)
        d = cfg.DATASETS.get(dataset)
        if d is None or d["family"] != t.family: raise ValueError(f"dataset {dataset!r} does not hold the {t.family} schema")
        threads = max(1, min(256, int(threads or cfg.THREADS)))
        params = random_params(t, random) if rand else [str(p) for p in (params if params is not None else t.defaults())]
        if len(params) != len(t.params): raise ValueError(f"template {t.name} takes {len(t.params)} parameter(s)")
        rec = {"ts": time.time(), "template_id": t.id, "dataset": dataset, "threads": threads, "params": params,
               "t_program": None, "t_reference": None, "equal": None, "tier": None, "note": ""}
        rows, ref_rows = None, None
        entry = self.cache.best(t.id)
        if entry:
            rc, out, err, rec["t_program"] = run_program(entry["binary"], d["store_dir"], threads, params)
            rec["tier"], rec["paths"] = entry["tier"], parse_paths(err)
            err = "\n".join(ln for ln in err.splitlines() if not ln.startswith("PATH "))[-500:]
            if rc == 0: rows, rec["path"] = out, entry["tier"]
            else:                               # exit 3 = the program refuses (a guard failed); anything else is a fault
                rec["path"], rec["note"] = ("guard_fallback" if rc == 3 else "program_error"), err or f"exit {rc}"
        else:
            rec["path"] = "reference"
        if not entry or entry["tier"] != "optimized":
            self.agents.submit(t)               # queues the stage still missing; a no-op once it has been submitted
        if rows is None or race:
            ref_rows, rec["t_reference"] = self.reference.run(t, params, dataset, threads)
        if rows is None: rows = ref_rows
        elif race:
            rec["equal"] = compare(t.types, ref_rows, rows)[0] == "EXACT"
            if not rec["equal"]:                # a verified program disagreeing with the reference: stop using it
                self.cache.quarantine(t.id, entry["tier"], f"race mismatch for parameters {params}")
                left = self.cache.best(t.id)
                t.set_status(left["tier"] if left else "failed", f"{entry['tier']} program removed: its answer differed from the reference")
                rec["note"], rows = "program answer differed from the reference; program removed from the cache", ref_rows
        rec["t_answer"] = (rec["t_program"] or 0) + (rec["t_reference"] or 0) if rec["path"] in ("guard_fallback", "program_error") \
            else rec["t_program"] if rec["path"] in ("quick", "optimized") else rec["t_reference"]
        rec["rows"] = len(rows)
        with self.lock:
            runs = self.log.setdefault(t.id, [])
            rec["run"] = len(runs) + 1
            runs.append(rec)
            c = self.counters
            c["queries"] += 1; c[rec["path"]] += 1; c["races"] += bool(race and entry); c["mismatches"] += rec["equal"] is False
            self.file.write(json.dumps(rec) + "\n"); self.file.flush()
        return {**rec, "columns": t.columns, "types": t.types, "result": rows[:cfg.MAX_ROWS]}

    def executions(self, template_id=None, limit=5000):
        with self.lock:
            if template_id: return list(self.log.get(template_id, []))[-limit:]
            return sorted((r for runs in self.log.values() for r in runs), key=lambda r: r["ts"])[-limit:]

    def summary(self, template_id):
        """What the cumulative-time chart needs: mean times per path and the generation cost of each cached tier."""
        runs = self.executions(template_id)
        mean = lambda xs: sum(xs) / len(xs) if xs else None
        out = {"runs": len(runs), "paths": {}, "t_reference": mean([r["t_reference"] for r in runs if r["t_reference"]]), "tiers": {}}
        for r in runs: out["paths"][r["path"]] = out["paths"].get(r["path"], 0) + 1
        for e in self.cache.entries(template_id):
            tp = mean([r["t_program"] for r in runs if r["path"] == e["tier"]])
            gen, tr = e.get("generation_seconds"), out["t_reference"]
            first = next((r["run"] for r in runs if r["path"] == e["tier"]), None)
            out["tiers"][e["tier"]] = {"t_program": tp, "generation_seconds": gen, "first_run": first, "origin": e.get("origin"),
                                       "break_even_runs": gen / (tr - tp) if gen and tp and tr and tr > tp else None}
        return out
