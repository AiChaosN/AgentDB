"""Background compile queue. Each template goes through two stages: `quick` (stop at the first verified program) and
`optimize` (make it fast, keep it exact). Backends: `fake` replays an existing program after a delay; `claude` runs the
real coding agent in a fresh job directory. Whatever a backend leaves behind enters the cache only through the verifier."""
import itertools, json, os, queue, shutil, signal, subprocess, sys, threading, time
from . import config as cfg
from .cache import sha256
from .templates import Template, canonical

PROGRAM = "query"                              # a job must leave ./query (built by ./build.sh) in its directory
SOURCE_EXT = (".cpp", ".cc", ".h", ".hpp", ".sh", ".md")
STAGE_TEXT = {"quick": "Stop as soon as check.py says EXACT for the default and three other parameter sets.",
              "optimize": "The program in this directory is correct; make it faster, keep it exact."}
TIER = {"quick": "quick", "optimize": "optimized", "import": "optimized"}


def timeline(d):
    """{label: unix time} from an agent's timeline.log (the last entry wins)."""
    try: return {w[1]: int(w[0]) for w in (ln.split() for ln in open(os.path.join(d, "timeline.log"))) if len(w) == 2}
    except (OSError, ValueError): return {}


def recorded_seconds(d, stage):
    """How long the agent that wrote the program in d took. stage `quick`: start to the first exact program;
    `optimize`: from there to the end; `total`: start to the end."""
    tl = timeline(d)
    end, first = tl.get("final", max(tl.values(), default=None)), tl.get("first_correct")
    a, b = {"quick": (tl.get("start"), first), "optimize": (first, end), "total": (tl.get("start"), end)}[stage]
    return b - a if a is not None and b is not None and b > a else None


class Agents:
    def __init__(self, templates, cache, verifier, backend=None):
        self.templates, self.cache, self.verifier = templates, cache, verifier
        self.backend = backend or cfg.AGENT_BACKEND
        if self.backend not in ("fake", "claude"): raise ValueError(f"unknown agent backend {self.backend!r}")
        self.jobs, self.lock, self.seq, self.submitted = {}, threading.Lock(), itertools.count(1), set()
        self.queue, self.ready = queue.PriorityQueue(), False
        self.root = os.path.join(cfg.VAR, "jobs")
        os.makedirs(self.root, exist_ok=True)
        for _ in range(cfg.WORKERS): threading.Thread(target=self._worker, daemon=True).start()

    # ---- queue ------------------------------------------------------------------------------------------------
    def _new_job(self, t, stage, backend):
        with self.lock:
            jid = f"{time.strftime('%m%d-%H%M%S')}-{next(self.seq):03d}"
            job = {"id": jid, "template_id": t.id, "template": t.name, "stage": stage, "backend": backend, "status": "queued",
                   "created": time.time(), "started": None, "finished": None, "seconds": None, "error": None, "tokens": None,
                   "cost_usd": None, "report": None, "dir": os.path.join(self.root, jid), "log": []}
            self.jobs[jid] = job
        os.makedirs(job["dir"])
        return job

    def submit(self, t):
        """Queue the next stage this template still needs (each stage at most once per server run)."""
        stage = "quick" if not self.cache.best(t.id) else "optimize" if not self.cache.get(t.id, "optimized") else None
        with self.lock:
            if stage is None or (t.id, stage) in self.submitted: return None
            self.submitted.add((t.id, stage))
        job = self._new_job(t, stage, self.backend)
        if stage == "quick": t.set_status("compiling:quick", job["id"])
        self.queue.put((stage != "quick", job["created"], job["id"]))          # quick stages first: time to first program
        return job

    def _worker(self):
        while True:
            self._process(self.jobs[self.queue.get()[2]])

    def _process(self, job):
        t, stage = self.templates.get(job["template_id"]), job["stage"]
        job.update(status="running", started=time.time())
        if stage == "optimize": t.set_status("compiling:optimize", job["id"])
        try:
            info = {"fake": self._run_fake, "claude": self._run_claude, "import": self._run_import}[job["backend"]](job, t)
            self._install(job, t, info)
            job["status"] = "done"
        except Exception as e:                 # build error, verification failure, timeout, ...: never enters the cache
            job.update(status="failed", error=f"{e}"[:600])
            self._log(job, f"[runtime] FAILED: {e}")
        job["finished"] = time.time(); job["seconds"] = round(job["finished"] - job["started"], 3)
        if job["status"] == "done":
            t.set_status(TIER[stage], job["id"])
            if cfg.AUTO_OPTIMIZE: self.submit(t)   # quick -> queue the optimize stage
        elif stage != "import":
            t.set_status("failed" if stage == "quick" else "quick", f"{job['id']}: {job['error']}")

    def _install(self, job, t, info):
        binary = os.path.join(job["dir"], PROGRAM)
        if not os.path.isfile(binary): raise RuntimeError(f"no ./{PROGRAM} in the job directory")
        job["status"] = "verifying"
        self._log(job, f"[runtime] verifying ./{PROGRAM}: default + {cfg.VERIFY_SETS} generated parameter sets at {list(cfg.VERIFY_THREADS)} threads")
        job["report"] = rep = self.verifier.verify(t, binary)
        self._log(job, f"[runtime] verdicts {rep['counts']} in {rep['seconds']} s -> {'VERIFIED' if rep['verified'] else 'REJECTED'}")
        if not rep["verified"]:
            bad = next((r for r in rep["runs"] if r["verdict"] not in ("EXACT", "REFUSED")), rep["runs"][0])
            raise RuntimeError(f"verification failed: {bad['verdict']} for {bad['params']} at {bad['threads']} thread(s): {bad['why']}")
        sources = [os.path.join(job["dir"], f) for f in os.listdir(job["dir"]) if f.endswith(SOURCE_EXT)]
        elapsed = round(time.time() - job["started"], 3)
        self.cache.add(t.id, TIER[job["stage"]], binary, sources, {
            "origin": job["backend"], "job": job["id"], "job_seconds": elapsed, "report": rep, "tokens": info.get("tokens"),
            "cost_usd": info.get("cost_usd"), "replayed_from": info.get("replayed_from"),
            "generation_seconds": info.get("generation_seconds") or elapsed})
        job.update(tokens=info.get("tokens"), cost_usd=info.get("cost_usd"))
        self._log(job, f"[runtime] added to the program cache as tier '{TIER[job['stage']]}'")

    # ---- log --------------------------------------------------------------------------------------------------
    def _log(self, job, text):
        for ln in str(text).splitlines():
            if ln.strip() and len(job["log"]) < 20000: job["log"].append({"ts": time.time(), "text": ln[:500]})

    def _event(self, job, ev, info, raw=None):
        """One stream-json event of the agent: keep it in agent.log, show assistant text and tool names in the tail."""
        with open(os.path.join(job["dir"], "agent.log"), "a", encoding="utf-8") as f:
            f.write((raw if raw is not None else json.dumps(ev)).rstrip("\n") + "\n")
        if not isinstance(ev, dict): return
        if ev.get("type") == "assistant":
            for b in (ev.get("message") or {}).get("content") or []:
                if b.get("type") == "text": self._log(job, b.get("text", ""))
                elif b.get("type") == "tool_use":
                    a = b.get("input") or {}
                    arg = next((str(a[k]) for k in ("command", "file_path", "pattern", "path", "description") if a.get(k)), "")
                    self._log(job, f"[tool] {b.get('name')} {' '.join(arg.split())[:160]}")
        elif ev.get("type") == "result":
            u = ev.get("usage") or {}
            info["tokens"] = sum(v for k, v in u.items() if k.endswith("_tokens") and isinstance(v, int)) or None
            info["cost_usd"] = ev.get("total_cost_usd")
            info.update(turns=ev.get("num_turns"), result=ev.get("subtype"), agent_seconds=(ev.get("duration_ms") or 0) / 1000 or None,
                        models=sorted((ev.get("modelUsage") or {}).keys()))
            job.update(turns=info["turns"], agent_result=info["result"], agent_seconds=info["agent_seconds"],
                       cost_usd=info["cost_usd"], tokens=info["tokens"], models=info["models"])
            self._log(job, f"[result] {ev.get('subtype')}: {ev.get('num_turns')} turns, {info['tokens']} tokens, ${info['cost_usd']}")

    def public(self, job, full=False):
        out = {k: v for k, v in job.items() if k not in ("log", "report")}
        out["log_lines"], rep = len(job["log"]), job["report"]
        out["report"] = rep if full or not rep else {k: v for k, v in rep.items() if k != "runs"}
        return out

    def list(self):
        return [self.public(j) for j in sorted(self.jobs.values(), key=lambda j: j["created"], reverse=True)]

    def log(self, jid, since=0):
        if jid not in self.jobs: raise KeyError(f"unknown job {jid!r}")
        job = self.jobs[jid]
        lines = job["log"][max(0, since):]
        return {"job": self.public(job, full=True), "lines": lines, "next": max(0, since) + len(lines)}

    # ---- backends ---------------------------------------------------------------------------------------------
    def _recorded(self, t):
        """Directory of an agent-written program for the same SQL (comments, case and spacing aside), if there is one."""
        for b in self.templates.all():
            d = f"{cfg.FAMILIES[b.family]['param_dir']}/agents/{b.builtin}"
            if b.builtin and canonical(b.sql) == canonical(t.sql) and os.path.isfile(f"{d}/{b.builtin}"): return d, b.builtin
        return None, None

    def _copy_recorded(self, job, src, name):
        shutil.copy2(f"{src}/{name}", os.path.join(job["dir"], PROGRAM))
        for f in os.listdir(src):
            if f.endswith((".cpp", ".h", ".hpp", ".sh")): shutil.copy2(f"{src}/{f}", job["dir"])

    def _run_import(self, job, t):
        src = f"{cfg.FAMILIES[t.family]['param_dir']}/agents/{t.builtin}"
        self._log(job, f"[runtime] importing the agent-written program {src}/{t.builtin} (a snapshot is verified, then cached)")
        self._copy_recorded(job, src, t.builtin)
        return {"generation_seconds": recorded_seconds(src, "total"), "replayed_from": src}

    def _run_fake(self, job, t):
        src, name = self._recorded(t)
        stage, d = job["stage"], cfg.DATASETS[cfg.family_dev(t.family)]
        args = " ".join(t.defaults())
        say = lambda s: {"type": "assistant", "message": {"content": [{"type": "text", "text": s}]}}
        tool = lambda n, **a: {"type": "assistant", "message": {"content": [{"type": "tool_use", "name": n, "input": a}]}}
        script = {"quick": [
            say(f"[fake backend] This log is scripted. The program installed at the end is a copy of the one an agent wrote earlier for this SQL ({src or 'none recorded'})."),
            tool("Read", file_path=d["catalog_md"]),
            say("The store is columnar and mmap-able. Facts such as sort order, dense keys and zone maps are recorded per store, so each fast path needs a run-time check."),
            tool("Read", file_path="template.sql"),
            say(f"The template takes {len(t.params)} parameter(s): " + ", ".join(f"{p['name']} {p['type']}" for p in t.params) +
                ". Plan: parse them at start-up, read only the columns the query needs, keep a general path for stores where a fact does not hold."),
            tool("Write", file_path=f"{PROGRAM}.cpp"), tool("Bash", command="./build.sh"),
            tool("Bash", command=f"./{PROGRAM} {d['store_dir']} 1 {args} > out.txt && python3 check.py out.txt {args}"),
            say("check.py says EXACT for the default and three other parameter sets. Stopping here (quick stage).")],
            "optimize": [
            say(f"[fake backend] This log is scripted; the program is again a copy of the recorded one ({src})."),
            say("The program in this directory is correct. Timing it at 1 and 32 threads on the development store."),
            tool("Bash", command=f"for i in 1 2 3 4 5; do ./{PROGRAM} {d['store_dir']} 32 {args} > /dev/null; done"),
            say("Most of the time is the scan. Splitting it over blocks, skipping blocks with the zone maps where the recorded facts allow it."),
            tool("Edit", file_path=f"{PROGRAM}.cpp"), tool("Bash", command="./build.sh"),
            tool("Bash", command=f"python3 check.py out.txt {args}"),
            say("Still EXACT at 1 and 32 threads for every parameter set tried. Final.")]}[stage]
        for i, ev in enumerate(script):
            self._event(job, ev, {})
            if src is None and i == 3:
                raise RuntimeError("the fake backend only replays programs recorded for known templates; "
                                   "start the server with --agent claude to compile new SQL")
            time.sleep(cfg.FAKE_DELAY_S[stage] / len(script))
        self._copy_recorded(job, src, name)
        return {"generation_seconds": recorded_seconds(src, stage), "replayed_from": src}

    def prepare_dir(self, job, t):
        """Fill the job directory: the template, its parameters, oracle.py / check.py, and the prompt. -> prompt"""
        d, ds = job["dir"], cfg.DATASETS[cfg.family_dev(t.family)]
        open(f"{d}/template.sql", "w").write(t.sql)
        json.dump({"default": t.defaults(), "doc": t.doc, "params": t.params, "family": t.family}, open(f"{d}/params.json", "w"), indent=1)
        for mode in ("oracle", "check"):
            open(f"{d}/{mode}.py", "w").write(f"#!/usr/bin/env python3\nimport sys\nsys.path.insert(0, {cfg.DEMO!r})\n"
                                               f"from agentdb.agents import job_cli\njob_cli({mode!r}, {d!r}, sys.argv[1:])\n")
        if job["stage"] == "optimize":         # start from the quick program's sources
            src = self.cache.dir(t.id, "quick")
            for f in os.listdir(src) if os.path.isdir(src) else []:
                if f not in ("program", "meta.json"): shutil.copy2(os.path.join(src, f), d)
        fam = cfg.FAMILIES[t.family]
        task = open(fam["task_md"], encoding="utf-8").read()
        for old, new in ((("{DIR}", d), ("{CATALOG}", ds["catalog_md"]), ("{STORE_H}", ds["store_h"]), ("{STORE}", ds["store_dir"]),
                          ("{DATA_DOC}", ds["data_doc"]), ("{PROGRAM}", PROGRAM), ("{DATASET}", ds["label"])) if fam["placeholders"] else ()):
            task = task.replace(old, new)
        for old, new in () if fam["placeholders"] else (("$P/ProbeExp/param/queries/qNN.sql", f"{d}/template.sql"), ("$P/ProbeExp/param/params.json", f"{d}/params.json"),
                         ("$P/ProbeExp/e1_ingest/published/CATALOG.md", ds["catalog_md"]), ("$P/ProbeExp/e1_ingest/published/store.h", ds["store_h"]),
                         ("$P/ProbeExp/stores/agent_sf1/", ds["store_dir"] + "/"), ("$P/pilot/DATA.md", ds["data_doc"]),
                         ("$P/ProbeExp/param/oracle.py qNN $P/pilot/data/sf1", f"{d}/oracle.py"),
                         ("$P/ProbeExp/param/check.py qNN $P/pilot/data/sf1", f"{d}/check.py"),
                         ("$P/ProbeExp/param/agents/qNN/", d + "/"), ("qNN", PROGRAM), ("$P", cfg.P)):
            task = task.replace(old, new)
        params = "\n".join(f"- {p['name']} ({p['type']}), default `{p['default']}`: {p['doc']}" for p in t.params) or "- none"
        prompt = (f"You are the query compiler of the AgentDB runtime for one SQL template. Your working directory is the current "
                  f"directory, `{d}`. The program is called `{PROGRAM}`: source `{PROGRAM}.cpp`, built by `./build.sh` into `./{PROGRAM}`.\n\n"
                  f"Stage `{job['stage']}`: {STAGE_TEXT[job['stage']]}\n\n"
                  f"Template `{t.name}` (id {t.id}), also in `{d}/template.sql`:\n```sql\n{t.sql.strip()}\n```\n"
                  f"Parameters (also in `{d}/params.json`){': ' + t.doc if t.doc else ''}\n{params}\n\n"
                  f"The task description follows; \"the message that sent you here\" is this message.\n\n---\n\n{task}")
        open(f"{d}/prompt.md", "w").write(prompt)
        return prompt

    def _run_claude(self, job, t):
        d, info = job["dir"], {}
        prompt = self.prepare_dir(job, t)
        cmd = [cfg.CLAUDE_BIN, "-p", prompt, "--output-format", "stream-json", "--verbose", "--dangerously-skip-permissions",
               "--model", cfg.AGENT_MODEL, "--max-budget-usd", f"{cfg.AGENT_BUDGET_USD:g}"]
        if cfg.AGENT_DENY_TOOLS: cmd += ["--disallowedTools", *cfg.AGENT_DENY_TOOLS]
        self._log(job, f"[runtime] {cfg.CLAUDE_BIN} -p <prompt.md> --model {cfg.AGENT_MODEL} --max-budget-usd {cfg.AGENT_BUDGET_USD:g} (cwd {d})")
        proc = subprocess.Popen(cmd, cwd=d, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                text=True, errors="replace", start_new_session=True)
        timed_out = threading.Event()
        def expire():
            timed_out.set()
            try: os.killpg(proc.pid, signal.SIGKILL)
            except OSError: pass
        timer = threading.Timer(cfg.AGENT_TIMEOUT_S, expire); timer.start()
        try:
            for line in proc.stdout:
                try: ev = json.loads(line)
                except ValueError: ev = None; self._log(job, line)          # not JSON: an error message of the CLI
                self._event(job, ev, info, raw=line)
            rc = proc.wait()
        finally:
            timer.cancel()
        if timed_out.is_set(): raise RuntimeError(f"timeout: the agent was stopped after {cfg.AGENT_TIMEOUT_S:g} s")
        self._log(job, f"[runtime] agent process ended with exit code {rc}; building with ./build.sh")
        if not os.path.isfile(f"{d}/build.sh"): raise RuntimeError(f"the agent left no build.sh (agent exit code {rc})")
        job["status"] = "building"
        try: b = subprocess.run(["sh", "build.sh"], cwd=d, capture_output=True, text=True, errors="replace", timeout=900)
        except subprocess.TimeoutExpired: raise RuntimeError("build error: build.sh did not finish in 900 s")
        if b.returncode != 0: raise RuntimeError(f"build error (exit {b.returncode}): {(b.stderr or b.stdout).strip()[-400:]}")
        return info

    def import_existing(self):
        """Start-up: verify the agent-written programs that exist and cache them as tier `optimized`; restore the
        status of templates whose programs are already cached. A missing binary is skipped."""
        for t in self.templates.all():
            binary = f"{cfg.FAMILIES[t.family]['param_dir']}/agents/{t.builtin}/{t.builtin}" if t.builtin else None
            have = self.cache.get(t.id, "optimized")
            if binary and os.path.isfile(binary) and not (have and (have["sha256"] == sha256(binary) or have["origin"] != "import")):
                self._process(self._new_job(t, "import", "import"))
            elif self.cache.best(t.id) and t.status == "reference-only":
                t.set_status(self.cache.best(t.id)["tier"], "found in the program cache")
        self.ready = True


def job_cli(mode, job_dir, argv):
    """oracle.py / check.py of a job directory.  oracle: <p1> .. <pn>   check: <output_file | -> <p1> .. <pn>"""
    from .executor import Reference
    from .verifier import compare
    spec = json.load(open(os.path.join(job_dir, "params.json")))
    t = Template(open(os.path.join(job_dir, "template.sql")).read(), spec["params"], spec["family"])
    params = argv if mode == "oracle" else argv[1:]
    rows, _ = Reference().run(t, params, cfg.family_dev(t.family))
    if mode == "oracle":
        sys.stderr.write("# column types: " + " | ".join(t.types) + "\n")
        for r in rows: print("|".join(r))
        return
    text = sys.stdin.read() if argv[0] == "-" else open(argv[0]).read()
    act = [ln.split("|") for ln in text.split("\n") if ln != ""]
    verdict, why = compare(t.types, rows, act)
    print(f"{verdict} rows={len(act)} {why}".rstrip())
    sys.exit({"EXACT": 0, "APPROX": 2, "FAIL": 1}[verdict])
