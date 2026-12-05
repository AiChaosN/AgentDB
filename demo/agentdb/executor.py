"""Query execution: cached validated program if there is one, the reference engine (DuckDB) otherwise or on refusal."""
import datetime, json, os, random, statistics as st, threading, time
import duckdb
from . import config as cfg
from .templates import random_params
from .validator import compare, parse_paths, run_program


def fmt(v):                                    # canonical text of a value, as ProbeExp/param/oracle.py prints it
    if v is None: return "NULL"
    if isinstance(v, float): return repr(v)
    if isinstance(v, (datetime.date, datetime.datetime)): return v.isoformat()
    return str(v)


class Reference:
    """DuckDB on its own native storage, read-only, in-process. One connection per database file (a dataset has one
    file per version); queries on a file run one at a time so that `threads` (an instance-wide setting) and the
    measured time mean what they say."""
    def __init__(self):
        self.cons, self.guard = {}, threading.Lock()

    def _con(self, dataset, db=None):
        db = db or cfg.DATASETS[dataset]["reference_db"]
        with self.guard:
            if db not in self.cons:
                ok, why = cfg.dataset_status(dataset)
                if not ok: raise ValueError(f"dataset {dataset} is unavailable: {why}")
                con = duckdb.connect(db, read_only=True)
                con.execute("SET enable_external_access=false")      # templates come from the UI: no file access
                self.cons[db] = {"con": con, "lock": threading.Lock(), "threads": None}
            return self.cons[db]

    def close(self, db):
        """Forget the connection to a database file that is about to be deleted (an old version)."""
        with self.guard: c = self.cons.pop(db, None)
        if c:
            with c["lock"]: c["con"].close()

    def check(self, sql, dataset, db=None):
        st = self._con(dataset, db)["con"].extract_statements(sql)
        if len(st) != 1 or st[0].type != duckdb.StatementType.SELECT:
            raise ValueError("a template must be exactly one SELECT statement")

    def run(self, t, params, dataset, threads=None, db=None):
        """-> (rows as lists of strings, seconds). Sets t.columns / t.types."""
        c, threads = self._con(dataset, db), int(threads or cfg.THREADS)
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
    def __init__(self, templates, cache, reference, agents, versions, admission=None):
        self.templates, self.cache, self.reference, self.agents, self.versions = templates, cache, reference, agents, versions
        self.admission = admission
        self.log, self.lock = {}, threading.Lock()                 # template id -> executions, oldest first
        self.duels = {}                # (template id, program sha256, dataset, version) -> [(t_program, t_reference)], newest last
        self.counters = {k: 0 for k in ("queries", "reference", "quick", "optimized", "guard_fallback", "program_error",
                                        "races", "mismatches", "sampled")}
        os.makedirs(cfg.VAR, exist_ok=True)
        self.file = open(os.path.join(cfg.VAR, "executions.jsonl"), "a", encoding="utf-8")

    def standing(self, entry, tid, dataset, version):
        """Who answers a template that has a validated program -> (the program?, basis, comparison or None). Once the
        program and the reference have been compared RACE_WINDOW times on this data set and version, the side with the
        lower median over the last RACE_WINDOW comparisons answers; before that, the verdict of the validation gate,
        which timed both on the development store."""
        w = cfg.RACE_WINDOW
        with self.lock: d = list(self.duels.get((tid, entry.get("sha256"), dataset, version), ()))[-w:] if w > 0 else []
        if w > 0 and len(d) >= w:
            mp, mr = st.median(p for p, _ in d), st.median(r for _, r in d)
            return mp < mr, "sampled", {"program_s": mp, "reference_s": mr, "compared": len(d)}
        return entry.get("faster") is not False, "gate", None

    def standings(self, tid):
        """Per data set on which this template's program and the reference were compared: who answers there now."""
        entry, out = self.cache.best(tid), {}
        if not entry: return out
        with self.lock: keys = [k for k in self.duels if k[0] == tid and k[1] == entry.get("sha256")]
        for _, _, dataset, version in keys:
            if version != self.versions.current(dataset)["version"]: continue
            by, basis, cmp = self.standing(entry, tid, dataset, version)
            with self.lock: n = len(self.duels[(tid, entry.get("sha256"), dataset, version)])
            out[dataset] = {"by": "program" if by else "reference", "basis": basis, "comparisons": n, **(cmp or {})}
        return out

    def execute(self, template_id, params=None, dataset=None, threads=None, race=False, rand=False):
        t = self.templates.get(template_id)
        dataset = dataset or cfg.family_dev(t.family)
        d = cfg.DATASETS.get(dataset)
        if d is None or d["family"] != t.family: raise ValueError(f"dataset {dataset!r} does not hold the {t.family} schema")
        ok, why = cfg.dataset_status(dataset)
        if not ok: raise ValueError(f"dataset {dataset} is unavailable: {why}")
        snap = self.versions.current(dataset)   # one snapshot per query: the program and the reference see the same version
        threads = max(1, min(256, int(threads or cfg.THREADS)))
        params = random_params(t, random) if rand else [str(p) for p in (params if params is not None else t.defaults())]
        if len(params) != len(t.params): raise ValueError(f"template {t.name} takes {len(t.params)} parameter(s)")
        rec = {"ts": time.time(), "template_id": t.id, "dataset": dataset, "version": snap["version"], "threads": threads, "params": params,
               "t_program": None, "t_reference": None, "equal": None, "tier": None, "note": "", "sampled": False}
        rows, ref_rows, prog = None, None, None
        entry = self.cache.best(t.id)           # the best validated program, whatever the gate said about its speed
        by_program, basis, duel = self.standing(entry, t.id, dataset, snap["version"]) if entry else (False, None, None)
        with self.lock: n = len(self.log.get(t.id, ())) + 1
        sample = bool(entry) and not race and cfg.RACE_EVERY > 0 and n % cfg.RACE_EVERY == 0       # the production check
        both = bool(entry) and (race or sample)
        if entry and (by_program or both):
            prog = run_program(entry["binary"], snap["store_dir"], threads, params)
            rec["t_program"], rec["tier"], rec["paths"] = prog[3], entry["tier"], parse_paths(prog[2])
            rec["standing"] = {"by": "program" if by_program else "reference", "basis": basis, **(duel or {})}
        if entry and by_program:
            rc, err = prog[0], "\n".join(ln for ln in prog[2].splitlines() if not ln.startswith("PATH "))[-500:]
            if rc == 0: rows, rec["path"] = prog[1], entry["tier"]
            else:                               # exit 3 = the program refuses (a guard failed); anything else is a fault
                rec["path"], rec["note"] = ("guard_fallback" if rc == 3 else "program_error"), err or f"exit {rc}"
        else:
            rec["path"] = "reference"
            if entry:
                rec["note"] = "a validated program exists but was not faster than the reference on the development store" if basis == "gate" else \
                    f"the program was slower than the reference over the last {duel['compared']} compared runs on this data set"
                rec["note"] += "; this run compares the two again" if both else ""
        if rows is None or both:
            ref_rows, rec["t_reference"] = self.reference.run(t, params, dataset, threads, db=snap["reference_db"])
        if rows is None: rows = ref_rows
        if both and prog[0] == 0:               # both ran and the program gave an answer: compare answers, keep the times
            rec["equal"] = compare(t.types, ref_rows, prog[1])[0] == "EXACT"
            rec["sampled"] = sample
            if not rec["equal"]:                # a validated program disagreeing with the reference: stop using it
                self.cache.quarantine(t.id, entry["tier"], f"mismatch for parameters {params}")
                left = self.cache.best(t.id)
                t.set_status(left["tier"] if left else "failed", f"{entry['tier']} program removed: its answer differed from the reference")
                rec["note"], rows = "program answer differed from the reference; program removed from the cache", ref_rows
            else:
                with self.lock:
                    q = self.duels.setdefault((t.id, entry.get("sha256"), dataset, snap["version"]), [])
                    q.append((rec["t_program"], rec["t_reference"])); del q[:-50]
        rec["t_answer"] = (rec["t_program"] or 0) + (rec["t_reference"] or 0) if rec["path"] in ("guard_fallback", "program_error") \
            else rec["t_program"] if rec["path"] in ("quick", "optimized") else rec["t_reference"]
        rec["rows"] = len(rows)
        if self.admission is None: self.agents.submit(t)           # no rule: queue the stage still missing at once
        else:
            self.admission.record(t.id, rec["t_answer"])
            if self.admission.state(t.id)["admitted"]: self.agents.submit(t)   # a no-op once the stage has been submitted
        with self.lock:
            runs = self.log.setdefault(t.id, [])
            rec["run"] = len(runs) + 1
            runs.append(rec)
            c = self.counters
            c["queries"] += 1; c[rec["path"]] += 1; c["races"] += bool(race and entry); c["mismatches"] += rec["equal"] is False
            c["sampled"] += bool(rec["sampled"])
            self.file.write(json.dumps(rec) + "\n"); self.file.flush()
        return {**rec, "columns": t.columns, "types": t.types, "result": rows[:cfg.MAX_ROWS]}

    def served(self, dataset, t0, t1):
        """How many queries on a dataset started between two moments (the ones a version build did not block)."""
        with self.lock: return sum(1 for runs in self.log.values() for r in runs if r["dataset"] == dataset and t0 <= r["ts"] < t1)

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
                                       "cost_usd": e.get("cost_usd"), "recorded": e.get("recorded"), "added": e.get("added"),
                                       "replay": e.get("replay"), "break_even_runs": gen / (tr - tp) if gen and tp and tr and tr > tp else None}
        return out
