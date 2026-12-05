"""The runtime (all parts wired together) and its HTTP API.   python3 -m agentdb.server [--port 8765] [--agent fake|claude]"""
import argparse, json, os, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse
import duckdb
from . import config as cfg
from .agents import Agents
from .boundary import boundary
from .cache import Cache
from .executor import Executor, Reference
from .templates import Template, Templates, n_params
from .txn import TxnDemo
from .verifier import Verifier


class Runtime:
    def __init__(self, backend=None):
        os.makedirs(cfg.VAR, exist_ok=True)
        self.started = time.time()
        self.templates = Templates()
        self.templates.load_builtin(); self.templates.load_saved()
        self.cache, self.reference = Cache(), Reference()
        self.verifier = Verifier(self.reference)
        self.agents = Agents(self.templates, self.cache, self.verifier, backend)
        self.executor = Executor(self.templates, self.cache, self.reference, self.agents)
        self.txn, self.stores = TxnDemo(), {}
        threading.Thread(target=self.agents.import_existing, daemon=True).start()      # verify + cache existing programs

    def state(self, lite=False):
        datasets = {}
        for name, d in cfg.DATASETS.items():
            datasets[name] = dict(d)
            if not lite:
                if name not in self.stores:
                    try: self.stores[name] = cfg.store_facts(name)
                    except OSError as e: self.stores[name] = {"error": str(e)}
                datasets[name]["store"] = self.stores[name]
        entries = [dict(m, report={k: v for k, v in m["report"].items() if k != "runs" or not lite}) for m in self.cache.entries()]
        templates = []
        for t in self.templates.all():
            tiers = [m["tier"] for m in entries if m["template_id"] == t.id]
            templates.append(dict(t.public(), tiers=tiers, runs=len(self.executor.log.get(t.id, ()))))
        jobs = self.agents.list()
        return {"ready": self.agents.ready, "backend": self.agents.backend, "started": self.started, "now": time.time(),
                "config": {"threads": cfg.THREADS, "verify_sets": cfg.VERIFY_SETS, "verify_threads": cfg.VERIFY_THREADS,
                           "fake_delay_s": cfg.FAKE_DELAY_S, "model": cfg.AGENT_MODEL, "budget_usd": cfg.AGENT_BUDGET_USD},
                "datasets": datasets, "templates": templates, "cache": entries, "jobs": jobs,
                "counters": dict(self.executor.counters, templates=len(templates), programs=len(entries),
                                 jobs_failed=sum(j["status"] == "failed" for j in jobs))}

    def register(self, body):
        dataset = body.get("dataset") or next(iter(cfg.DATASETS))
        if dataset not in cfg.DATASETS: raise ValueError(f"unknown dataset {dataset!r}")
        sql, family = (body.get("sql") or "").strip(), cfg.DATASETS[dataset]["family"]
        if not sql: raise ValueError("sql is empty")
        params = [p if isinstance(p, dict) else {"default": p} for p in body.get("params") or []]
        self.reference.check(sql, cfg.family_dev(family))
        probe = Template(sql, params, family)                        # not registered until its defaults have run
        if n_params(sql) == len(params): self.reference.run(probe, probe.defaults(), cfg.family_dev(family))
        t = self.templates.register(sql, params, family, name=body.get("name") or None, doc=body.get("doc", ""))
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
        if route == ("GET", "boundary"): return boundary()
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


def make_server(port=8765, backend=None, host="127.0.0.1"):
    """-> (http server, runtime); call serve_forever() on the first. Port 0 picks a free port."""
    rt = Runtime(backend)
    httpd = ThreadingHTTPServer((host, port), type("BoundHandler", (Handler,), {"rt": rt}))
    httpd.daemon_threads = True
    return httpd, rt


def main():
    ap = argparse.ArgumentParser(description="AgentDB demo runtime")
    ap.add_argument("--port", type=int, default=8765)
    ap.add_argument("--host", default="127.0.0.1", help="bind address (the API runs SQL and starts agents: keep it local)")
    ap.add_argument("--agent", choices=("fake", "claude"), default=cfg.AGENT_BACKEND)
    a = ap.parse_args()
    httpd, rt = make_server(a.port, a.agent, a.host)
    print(f"AgentDB demo: http://{a.host}:{httpd.server_address[1]}/   agent backend: {rt.agents.backend}   state: {cfg.VAR}", flush=True)
    try: httpd.serve_forever()
    except KeyboardInterrupt: print("bye")


if __name__ == "__main__":
    main()
