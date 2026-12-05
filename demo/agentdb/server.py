"""The runtime (all parts wired together) and its HTTP API.
   python3 -m agentdb.server [--port 8765] [--agent fake|replay|claude] [--replay-speed N]"""
import argparse, atexit, json, os, shutil, signal, sys, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse
import duckdb
from . import config as cfg
from .admission import Admission
from .agents import Agents, REPLAY_OUTCOMES, recorded_rate
from .boundary import boundary
from .cache import Cache
from .executor import Executor, Reference
from . import factbreak
from .templates import Template, Templates, n_params
from .txn import TxnDemo
from .validator import Validator
from .versions import Versions


class Runtime:
    def __init__(self, backend=None, scratch=None):
        os.makedirs(cfg.VAR, exist_ok=True)
        self.started = time.time()
        self.templates = Templates()
        self.templates.load_builtin(); self.templates.load_saved()
        self.withdrawn = factbreak.install()                 # stores with a recorded fact withdrawn (the fallback demonstration)
        self.cache, self.reference = Cache(), Reference()
        self.versions = Versions(self.reference)
        self.validator = Validator(self.reference, self.versions)
        self.admission = Admission(self.cache)
        self.agents = Agents(self.templates, self.cache, self.validator, backend, self.admission)
        self.executor = Executor(self.templates, self.cache, self.reference, self.agents, self.versions, self.admission)
        self.versions.recheck, self.versions.served = self.recheck, self.executor.served
        self.txn, self.stores = TxnDemo(scratch), {}
        threading.Thread(target=self.agents.import_existing, daemon=True).start()      # validate + cache existing programs

    def recheck(self, dataset):
        """After a version switch: every cached program of the family answers its default parameters on the new version
        and is compared with the reference on the same version. Nothing is recompiled."""
        out = []
        for t in self.templates.all():
            if t.family != cfg.DATASETS[dataset]["family"] or not self.cache.best(t.id): continue
            r = self.executor.execute(t.id, None, dataset, race=True)
            out.append({"template": t.name, "template_id": t.id, **{k: r.get(k) for k in ("path", "tier", "equal", "t_program", "t_reference", "rows", "version", "note", "params")},
                        "paths": r.get("paths") or {}, "first_row": " | ".join(r["result"][0])[:200] if r["result"] else ""})
        return out

    def _store(self, name):
        """Facts of the store of a dataset's current version (parsed once per version)."""
        snap = self.versions.current(name)
        key = (name, snap["version"])
        if key not in self.stores:
            try: self.stores[key] = dict(cfg.store_facts(name, snap["store_dir"]), version=snap["version"])
            except (OSError, ValueError, KeyError) as e: self.stores[key] = {"error": f"{type(e).__name__}: {e}"}
        return self.stores[key]

    def state(self, lite=False):
        datasets = {}
        for name, d in cfg.DATASETS.items():
            ok, why = cfg.dataset_status(name)
            datasets[name] = dict(d, available=ok, unavailable_reason=why, version=self.versions.current(name)["version"],
                                  versioned=name in cfg.MAINT["datasets"])
            if not lite: datasets[name]["store"] = self._store(name) if ok else {"error": why}
        families = {f: {"label": v["label"], "datasets": [n for n, d in cfg.DATASETS.items() if d["family"] == f],
                        "dev": next((n for n, d in cfg.DATASETS.items() if d["family"] == f and d.get("dev")), None)} for f, v in cfg.FAMILIES.items()}
        entries = [dict(m, report={k: v for k, v in m["report"].items() if k != "runs" or not lite}) for m in self.cache.entries()]
        jobs, templates = self.agents.list(), []
        for t in self.templates.all():
            tiers = [m["tier"] for m in entries if m["template_id"] == t.id]
            mine = [j for j in jobs if j["template_id"] == t.id and j["stage"] != "import"]           # newest first
            last = mine[0] if mine else None
            rec = self.agents.recording(t) if self.agents.backend == "fake" and not tiers else None
            templates.append(dict(t.public(), tiers=tiers, runs=len(self.executor.log.get(t.id, ())),
                                  admission=self.admission.state(t.id), standings=self.executor.standings(t.id),
                                  replayable=None if self.agents.backend != "fake" else bool(tiers or rec),
                                  job=last and {k: last.get(k) for k in ("id", "stage", "status", "started", "error", "failure", "simulated", "replay", "limits", "cost_usd", "seconds")}))
        rate = recorded_rate(self.agents.recordings)
        return {"ready": self.agents.ready, "backend": self.agents.backend, "started": self.started, "now": time.time(),
                "config": {"threads": cfg.THREADS, "validation_sets": cfg.VERIFY_SETS, "validation_threads": cfg.VERIFY_THREADS,
                           "replay_delay_s": cfg.FAKE_DELAY_S, "replay_speed": cfg.REPLAY_SPEED, "model": cfg.AGENT_MODEL,
                           "budget_usd": cfg.AGENT_BUDGET_USD, "timeout_s": cfg.AGENT_TIMEOUT_S, "machine_usd_per_hour": cfg.MACHINE_USD_PER_HOUR,
                           "agent_usd_per_hour": rate, "replay_outcomes": REPLAY_OUTCOMES, "admission": self.admission.policy(),
                           "race_every": cfg.RACE_EVERY, "race_window": cfg.RACE_WINDOW},
                "recordings": [{k: r.get(k) for k in ("name", "family", "sql", "params", "doc", "recorded", "source")}
                               | {"stages": {k: {x: v.get(x) for x in ("seconds", "cost_usd", "tokens", "turns", "model")} | {"lines": len(v["lines"])} for k, v in r["stages"].items()}}
                               for r in self.agents.recordings],
                "datasets": datasets, "families": families, "templates": templates, "cache": entries, "jobs": jobs,
                "counters": dict(self.executor.counters, templates=len(templates), programs=len(entries),
                                 jobs_failed=sum(j["status"] == "failed" for j in jobs))}

    def register(self, body):
        dataset = body.get("dataset") or next(iter(cfg.DATASETS))
        if dataset not in cfg.DATASETS: raise ValueError(f"unknown dataset {dataset!r}")
        sql, family = (body.get("sql") or "").strip(), cfg.DATASETS[dataset]["family"]
        if not sql: raise ValueError("sql is empty")
        replay = body.get("replay") or None
        if replay and replay not in REPLAY_OUTCOMES: raise ValueError(f"replay must be one of {', '.join(REPLAY_OUTCOMES)}")
        params = [p if isinstance(p, dict) else {"default": p} for p in body.get("params") or []]
        dev = cfg.family_dev(family)
        snap = self.versions.current(dev)
        self.reference.check(sql, dev, snap["reference_db"])
        probe = Template(sql, params, family)                        # not registered until its defaults have run
        if n_params(sql) == len(params): self.reference.run(probe, probe.defaults(), dev, db=snap["reference_db"])
        t = self.templates.register(sql, params, family, name=body.get("name") or None, doc=body.get("doc", ""), replay=replay)
        if t.columns is None: t.columns, t.types = probe.columns, probe.types
        return t.public()

    def query(self, b):
        kw = {"dataset": b.get("dataset"), "threads": b.get("threads"), "race": bool(b.get("race"))}
        count = max(1, min(50, int(b.get("count") or 1)))
        if count == 1:
            return self.executor.execute(b.get("template_id"), b.get("params"), rand=bool(b.get("random")), **kw)
        runs = [self.executor.execute(b.get("template_id"), b.get("params"), rand=bool(b.get("random")), **kw) for _ in range(count)]
        return {"batch": [{k: v for k, v in r.items() if k not in ("result", "columns", "types")} for r in runs]}

    def handle(self, method, parts, q, body):
        if parts[:1] != ["api"]: raise KeyError("not found")
        route = (method, *parts[1:])
        if route == ("GET", "state"): return self.state(lite=q.get("lite") == "1")
        if route == ("POST", "query"): return self.query(body)
        if route == ("POST", "templates"): return self.register(body)
        if len(route) == 4 and route[::3] == ("POST", "retry") and route[1] == "templates":
            job = self.agents.retry(self.templates.get(route[2]))
            return {"queued": bool(job), "job": job and job["id"]}
        if len(route) == 4 and route[::3] == ("POST", "admit") and route[1] == "templates":      # a stage requested by hand
            t = self.templates.get(route[2]); stage = self.admission.force(t.id)
            job = self.agents.submit(t) if stage else None
            return {"stage": stage, "queued": bool(job), "job": job and job["id"], "admission": self.admission.state(t.id),
                    "replayable": None if self.agents.backend != "fake" else bool(self.agents.recording(t))}
        if route == ("POST", "admission"):
            return self.admission.set(body.get("mode"), body.get("theta"), body.get("usd_per_hour"))
        if route == ("GET", "executions"):
            tid = q.get("template_id")
            return {"executions": self.executor.executions(tid), "summary": self.executor.summary(tid) if tid else None}
        if len(route) == 4 and route[::3] == ("GET", "log") and route[1] == "jobs":
            return self.agents.log(route[2], int(q.get("since") or 0))
        if route == ("GET", "txn", "status"): return self.txn.status()
        if route == ("POST", "txn", "prepare"): return self.txn.prepare()
        if route == ("POST", "txn", "start"): return self.txn.start(body.get("kill_after_ms"), body.get("kill_after_lines"), bool(body.get("fsync")))
        if route == ("POST", "txn", "kill"): return self.txn.kill()
        if route == ("POST", "txn", "race"): return self.txn.race()
        if route == ("POST", "txn", "powercut"): return self.txn.powercut(body.get("commit"), body.get("survive") or "random", body.get("seed"))
        if route == ("GET", "data"): return self.versions.status()
        if route == ("POST", "data", "apply"): return self.versions.apply(body.get("dataset") or cfg.MAINT["datasets"][0], body.get("batch"))
        if route == ("POST", "data", "reset"): return self.versions.reset(body.get("dataset") or cfg.MAINT["datasets"][0])
        if route == ("GET", "boundary"): return boundary(recorded_rate(self.agents.recordings))
        raise KeyError(f"no such endpoint: {method} /{'/'.join(parts)}")


class Handler(BaseHTTPRequestHandler):
    rt, protocol_version = None, "HTTP/1.1"

    def log_message(self, *a): pass

    def _send(self, code, body, ctype="application/json"):
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(code)
        for k, v in (("Content-Type", ctype), ("Content-Length", str(len(data))), ("Cache-Control", "no-store")): self.send_header(k, v)
        self.end_headers()
        self.wfile.write(data)

    def _serve(self, method):
        url = urlparse(self.path)
        parts = [p for p in url.path.split("/") if p]
        try:
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or b"{}") if method == "POST" else {}
            if method == "GET" and not parts:
                return self._send(200, open(os.path.join(cfg.DEMO, "ui", "index.html"), "rb").read(), "text/html; charset=utf-8")
            if not isinstance(body, dict): raise ValueError("the request body must be a JSON object")
            self._send(200, self.rt.handle(method, parts, {k: v[0] for k, v in parse_qs(url.query).items()}, body))
        except KeyError as e: self._send(404, {"error": str(e.args[0]) if e.args else "not found"})
        except (ValueError, TypeError, duckdb.Error) as e: self._send(400, {"error": str(e)})
        except Exception as e: self._send(500, {"error": f"{type(e).__name__}: {e}"})

    def do_GET(self): self._serve("GET")
    def do_POST(self): self._serve("POST")


def scratch_dir(port):
    """Memory-backed scratch directory of the server on this port (power-cut states); removed when the server ends."""
    return cfg.SCRATCH or os.path.join("/dev/shm" if os.path.isdir("/dev/shm") else os.path.join(cfg.VAR, "scratch"), f"agentdb_demo_{port}")


def make_server(port=8765, backend=None, host="127.0.0.1"):
    """-> (http server, runtime); call serve_forever() on the first. Port 0 picks a free port."""
    handler = type("BoundHandler", (Handler,), {"rt": None})
    httpd = ThreadingHTTPServer((host, port), handler)             # bind first: the scratch directory is named after the port
    httpd.daemon_threads = True
    scratch = scratch_dir(httpd.server_address[1])
    shutil.rmtree(scratch, ignore_errors=True)                     # left behind by a server that was killed
    atexit.register(shutil.rmtree, scratch, ignore_errors=True)
    handler.rt = rt = Runtime(backend, scratch)
    return httpd, rt


def main():
    ap = argparse.ArgumentParser(description="AgentDB demo runtime")
    ap.add_argument("--port", type=int, default=8765)
    ap.add_argument("--host", default="127.0.0.1", help="bind address (the API runs SQL and starts agents: keep it local)")
    ap.add_argument("--agent", choices=("fake", "replay", "claude", "mini"), default=cfg.AGENT_BACKEND,
                    help="claude, mini = live agent sessions (cost money; mini = the open-source mini-SWE-agent, first stage "
                         "about 1.5 minutes); replay (= fake) = recorded sessions, no network")
    ap.add_argument("--replay-speed", type=float, default=None, help="replay mode: recorded time / N (1 = real time; default: fixed short delays)")
    a = ap.parse_args()
    if a.replay_speed is not None: cfg.REPLAY_SPEED = a.replay_speed
    httpd, rt = make_server(a.port, a.agent, a.host)
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))          # `kill <pid>`: leave through atexit (removes the scratch directory)
    mode = "replay of recorded sessions (no agent runs)" if rt.agents.backend == "fake" else \
        f"live agent sessions ({cfg.MINI_MODEL + ', mini-SWE-agent' if rt.agents.backend == 'mini' else cfg.AGENT_MODEL})"
    print(f"AgentDB demo: http://{a.host}:{httpd.server_address[1]}/#tour   agent mode: {mode}   state: {cfg.VAR}", flush=True)
    try: httpd.serve_forever()
    except KeyboardInterrupt: print("bye")


if __name__ == "__main__":
    main()
