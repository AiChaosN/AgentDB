"""Background compile queue. Each template goes through two stages: `quick` (stop at the first validated program) and
`optimize` (make it fast, keep it exact). Backends: `claude` runs the real coding agent in a fresh job directory;
`fake` is the replay mode: it replays a recorded session (its program, and its log when one was kept) at a multiple of
the recorded speed and never contacts an agent. Whatever a backend leaves behind enters the cache only through the
validator, which runs for real in both modes."""
import itertools, json, math, os, queue, shutil, signal, subprocess, sys, threading, time
from . import config as cfg
from .cache import sha256
from .templates import Template, canonical

PROGRAM = "query"                              # a job must leave ./query (built by ./build.sh) in its directory
SOURCE_EXT = (".cpp", ".cc", ".h", ".hpp", ".sh", ".md")
STAGE_TEXT = {"quick": "Stop as soon as check.py says EXACT for the default and three other parameter sets.",
              "optimize": "The program in this directory is correct; make it faster, keep it exact."}
TIER = {"quick": "quick", "optimize": "optimized", "import": "optimized"}
REPLAY_OUTCOMES = {"timeout": "the agent runs into the time limit", "budget": "the agent uses up its budget before it leaves a program",
                   "wrong_program": "the agent leaves a program that gives wrong answers (it drops a row; the validation rejects it)"}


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


def recorded_when(d):
    """When the agent that wrote the program in d finished (unix time), or None."""
    tl = timeline(d)
    return tl.get("final", max(tl.values(), default=None))


def failure_kind(job):
    """Why a job failed, for the UI: timeout | budget | no_program | build | validation | no_recording | error."""
    e = job.get("error") or ""
    if e.startswith("timeout"): return "timeout"
    if (job.get("agent_result") or "").startswith("error_max_budget"): return "budget"
    if "left no build.sh" in e or e.startswith("no ./"): return "no_program"     # the session ended early: network, credentials, a crash of the CLI
    if e.startswith("build error"): return "build"
    if e.startswith("validation failed"): return "validation"
    if e.startswith("no recorded session"): return "no_recording"
    return "error"


def recorded_rate(recordings):
    """Dollars per hour of agent work in the recorded sessions that kept their cost -> {usd_per_hour, usd, seconds, sessions,
    recorded} or None. Used to price a generation whose own cost was not recorded."""
    st = [(r, s) for r in recordings for s in r["stages"].values() if s.get("cost_usd") and s.get("seconds")]
    if not st: return None
    usd, sec = sum(s["cost_usd"] for _, s in st), sum(s["seconds"] for _, s in st)
    return {"usd_per_hour": round(usd / sec * 3600, 2), "usd": round(usd, 2), "seconds": round(sec), "sessions": sorted({r["name"] for r, _ in st}),
            "recorded": max(r.get("recorded") or 0 for r, _ in st) or None}


def load_recordings():
    """Recorded sessions for the replay mode: <RECORDED_DIR>/<name>/session.json (written by record_session.py)."""
    out = []
    for name in sorted(os.listdir(cfg.RECORDED_DIR)) if os.path.isdir(cfg.RECORDED_DIR) else []:
        try: r = json.load(open(os.path.join(cfg.RECORDED_DIR, name, "session.json")))
        except (OSError, ValueError): continue
        out.append(dict(r, dir=os.path.join(cfg.RECORDED_DIR, name)))
    return out


class Agents:
    def __init__(self, templates, cache, validator, backend=None, admission=None):
        self.templates, self.cache, self.validator, self.admission = templates, cache, validator, admission
        self.backend = backend or cfg.AGENT_BACKEND
        if self.backend == "replay": self.backend = "fake"
        if self.backend not in ("fake", "claude", "mini"): raise ValueError(f"unknown agent backend {self.backend!r}")
        self.recordings = load_recordings()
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
                   "cost_usd": None, "report": None, "dir": os.path.join(self.root, jid), "log": [], "failure": None, "replay": None,
                   "simulated": None, "limits": {"budget_usd": cfg.AGENT_BUDGET_USD, "timeout_s": cfg.AGENT_TIMEOUT_S}}
            self.jobs[jid] = job
        os.makedirs(job["dir"])
        return job

    def submit(self, t):
        """Queue the next stage this template still needs (each stage at most once per server run)."""
        stage = "quick" if not self.cache.best(t.id) else "optimize" if not self.cache.get(t.id, "optimized") else None
        if stage and self.backend == "fake" and self.recording(t) is None:
            return None                         # replay mode without a recorded session for this SQL: it stays reference-only
        with self.lock:
            if stage is None or (t.id, stage) in self.submitted: return None
            self.submitted.add((t.id, stage))
        job = self._new_job(t, stage, self.backend)
        if stage == "quick": t.set_status("compiling:quick", job["id"])
        self.queue.put((stage != "quick", job["created"], job["id"]))          # quick stages first: time to first program
        return job

    def retry(self, t):
        """Allow the stage a template still needs to be queued again (after a failed job)."""
        with self.lock: self.submitted -= {(t.id, "quick"), (t.id, "optimize")}
        return self.submit(t)

    def _worker(self):
        while True:
            self._process(self.jobs[self.queue.get()[2]])

    def _process(self, job):
        t, stage = self.templates.get(job["template_id"]), job["stage"]
        job.update(status="running", started=time.time())
        if stage == "optimize": t.set_status("compiling:optimize", job["id"])
        try:
            info = {"fake": self._run_fake, "claude": self._run_claude, "mini": self._run_mini, "import": self._run_import}[job["backend"]](job, t)
            self._install(job, t, info)
            job["status"] = "done"
        except Exception as e:                 # build error, validation failure, timeout, ...: never enters the cache
            job.update(status="failed", error=f"{e}"[:600])
            job["failure"] = failure_kind(job)
            self._log(job, f"[runtime] FAILED: {e}")
            self._log(job, "[runtime] nothing entered the program cache; the reference engine keeps answering this template")
        job["finished"] = time.time(); job["seconds"] = round(job["finished"] - job["started"], 3)
        if job["status"] == "done":
            t.set_status(TIER[stage], job["id"])
            # quick -> the optimize stage: at once, unless an admission rule says a stage has to be earned first
            if cfg.AUTO_OPTIMIZE and (self.admission is None or self.admission.auto_optimize()): self.submit(t)
        elif stage != "import":
            t.set_status("failed" if stage == "quick" else "quick", f"{job['id']}: {job['error']}")

    def _install(self, job, t, info):
        binary = os.path.join(job["dir"], PROGRAM)
        if not os.path.isfile(binary): raise RuntimeError(f"no ./{PROGRAM} in the job directory")
        job["status"] = "validating"
        self._log(job, f"[runtime] validating ./{PROGRAM} against the reference engine: default + {cfg.VERIFY_SETS} generated parameter sets at {list(cfg.VERIFY_THREADS)} threads")
        job["report"] = rep = self.validator.validate(t, binary)
        self._log(job, f"[runtime] verdicts {rep['counts']} in {rep['seconds']} s -> {'VALIDATED' if rep['validated'] else 'REJECTED'}")
        if not rep["validated"]:
            bad = next((r for r in rep["runs"] if r["verdict"] not in ("EXACT", "REFUSED")), rep["runs"][0])
            raise RuntimeError(f"validation failed: {bad['verdict']} for {bad['params']} at {bad['threads']} thread(s): {bad['why']}")
        sources = [os.path.join(job["dir"], f) for f in os.listdir(job["dir"]) if f.endswith(SOURCE_EXT)]
        elapsed = round(time.time() - job["started"], 3)
        # performance gate: a validated program answers only if it beat the reference on the validation runs
        timed = [r for r in rep["runs"] if r["verdict"] == "EXACT" and r.get("threads") == cfg.THREADS and r.get("seconds") and r.get("reference_seconds")]
        speed = (math.exp(sum(math.log(r["reference_seconds"] / r["seconds"]) for r in timed) / len(timed))) if timed else None
        faster = speed is None or speed > 1.0
        self._log(job, f"[runtime] on the development store the program runs at {speed:.2f}x the reference's speed: "
                       + ("it will answer" if faster else "the reference keeps answering, the program is kept for the optimize stage") if speed else "[runtime] no timed runs: the program will answer")
        self.cache.add(t.id, TIER[job["stage"]], binary, sources, {
            "dev_speedup": speed and round(speed, 3), "faster": faster,
            "origin": job["backend"], "job": job["id"], "job_seconds": elapsed, "report": rep, "tokens": info.get("tokens"),
            "cost_usd": info.get("cost_usd"), "replayed_from": info.get("replayed_from"), "replay": job.get("replay"),
            "recorded": info.get("recorded") or (None if job["backend"] not in ("claude", "mini") else job["started"]),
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
            self._log(job, f"[result] {ev.get('subtype')}: {ev.get('num_turns')} turns, {info['tokens']:,} tokens, ${info['cost_usd'] or 0:.2f}")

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
    def recording(self, t):
        """What the replay mode has for this SQL (comments, case and spacing aside), or None: a recorded session (program
        per stage, the session's log, time and cost) or the program an agent wrote earlier for a built-in template."""
        for r in self.recordings:
            if canonical(r["sql"]) == canonical(t.sql) and os.path.isfile(os.path.join(r["dir"], "quick", PROGRAM)):
                return {"kind": "session", **r}
        for b in self.templates.all():
            d = f"{cfg.FAMILIES[b.family]['param_dir']}/agents/{b.builtin}"
            if b.builtin and canonical(b.sql) == canonical(t.sql) and os.path.isfile(f"{d}/{b.builtin}"):
                return {"kind": "program", "dir": d, "name": b.builtin, "recorded": recorded_when(d)}
        return None

    def _copy_recorded(self, job, src, name):
        shutil.copy2(f"{src}/{name}", os.path.join(job["dir"], PROGRAM))
        for f in os.listdir(src):
            if f.endswith((".cpp", ".h", ".hpp", ".sh")): shutil.copy2(f"{src}/{f}", job["dir"])

    def _run_import(self, job, t):
        src = f"{cfg.FAMILIES[t.family]['param_dir']}/agents/{t.builtin}"
        self._log(job, f"[runtime] importing the agent-written program {src}/{t.builtin} (a snapshot is validated, then cached)")
        self._copy_recorded(job, src, t.builtin)
        info = {"generation_seconds": recorded_seconds(src, "total"), "replayed_from": src, "recorded": recorded_when(src)}
        gen = os.path.join(src, "generation.json")       # written when the program was installed from a billed run
        if os.path.exists(gen):
            g = json.load(open(gen))
            cost = [g[k]["cost_usd"] for k in ("quick", "optimize") if g.get(k) and g[k].get("cost_usd") is not None]
            if cost: info["cost_usd"] = round(sum(cost), 4)
            secs = [g[k]["seconds"] for k in ("quick", "optimize") if g.get(k) and g[k].get("seconds")]
            if secs: info["generation_seconds"] = round(sum(secs), 1)
        return info

    def _scripted(self, t, stage, src):
        """Stand-in lines for a recorded program whose session log was not kept."""
        d, args = cfg.DATASETS[cfg.family_dev(t.family)], " ".join(t.defaults())
        if stage == "quick": return [
            f"[replay] The log of this session was not kept. The lines below are a scripted summary of the usual steps, not what the agent wrote; the program is the recorded one ({src}).",
            f"[tool] Read {d['catalog_md']}",
            "The store is columnar and mmap-able. Facts such as sort order, dense keys and zone maps are recorded per store, so each fast path needs a run-time check.",
            "[tool] Read template.sql",
            f"The template takes {len(t.params)} parameter(s): " + ", ".join(f"{p['name']} {p['type']}" for p in t.params) +
            ". Plan: parse them at start-up, read only the columns the query needs, keep a general path for stores where a fact does not hold.",
            f"[tool] Write {PROGRAM}.cpp", "[tool] Bash ./build.sh",
            f"[tool] Bash ./{PROGRAM} {d['store_dir']} 1 {args} > out.txt && python3 check.py out.txt {args}",
            "check.py says EXACT for the default and three other parameter sets. Stopping here (quick stage)."]
        return [f"[replay] The log of this session was not kept; scripted summary, recorded program ({src}).",
                "The program in this directory is correct. Timing it at 1 and 32 threads on the development store.",
                f"[tool] Bash for i in 1 2 3 4 5; do ./{PROGRAM} {d['store_dir']} 32 {args} > /dev/null; done",
                "Most of the time is the scan. Splitting it over blocks, skipping blocks with the zone maps where the recorded facts allow it.",
                f"[tool] Edit {PROGRAM}.cpp", "[tool] Bash ./build.sh", f"[tool] Bash python3 check.py out.txt {args}",
                "Still EXACT at 1 and 32 threads for every parameter set tried. Final."]

    def _run_fake(self, job, t):
        """Replay mode. Nothing is generated: the recorded program for this SQL is installed after the recorded log has
        been replayed, faster than it happened. The validation that follows is real."""
        rec, stage, outcome = self.recording(t), job["stage"], t.replay if t.replay in REPLAY_OUTCOMES else None
        if rec is None:
            self._log(job, "[replay] No session was recorded for this SQL.")
            raise RuntimeError("no recorded session for this SQL: the replay mode only replays sessions recorded earlier; "
                               "start the server with --agent claude to compile new SQL")
        if rec["kind"] == "session":
            st = rec["stages"].get(stage) or rec["stages"]["quick"]         # a session without an optimize stage: the quick program again
            sdir = os.path.join(rec["dir"], stage if stage in rec["stages"] else "quick")
            lines, seconds, when, kept = [(o, x) for o, x in st["lines"]], st.get("seconds"), st.get("started") or rec.get("recorded"), True
            info = {"generation_seconds": seconds, "cost_usd": st.get("cost_usd"), "tokens": st.get("tokens"), "replayed_from": sdir, "recorded": when}
        else:
            sdir, seconds, when, kept = rec["dir"], recorded_seconds(rec["dir"], stage), rec["recorded"], False
            lines = [(None, x) for x in self._scripted(t, stage, sdir)]
            info = {"generation_seconds": seconds, "replayed_from": sdir, "recorded": when}
        delay = (seconds or 0) / cfg.REPLAY_SPEED if cfg.REPLAY_SPEED > 0 and seconds else cfg.FAKE_DELAY_S[stage]
        job["replay"] = {"recorded": when, "recorded_seconds": seconds, "speed": round(seconds / delay, 1) if seconds and delay else None,
                         "log": "recorded" if kept else "scripted", "source": sdir, "cost_usd": info.get("cost_usd")}
        job["simulated"] = outcome
        self._log(job, f"[replay] Recorded session{time.strftime(' of %Y-%m-%d', time.localtime(when)) if when else ''}"
                       + (f", {seconds:,.0f} s of agent work" if seconds else "") + (f", replayed at {job['replay']['speed']:g}x" if job["replay"]["speed"] else "")
                       + ". No agent is running.")
        span = max((o for o, _ in lines if o is not None), default=0) or None
        cut = 0.5 if outcome in ("timeout", "budget") else 1.0                # a simulated failure stops half-way
        t0 = time.time()
        for i, (off, text) in enumerate(lines):
            at = (off / span if span and off is not None else i / max(1, len(lines))) * delay
            if at > cut * delay: break
            time.sleep(max(0.0, min(at - (time.time() - t0), delay)))
            self._log(job, text)
        time.sleep(max(0.0, cut * delay - (time.time() - t0)))
        if outcome == "timeout":
            self._log(job, "[replay] simulated outcome: the session is cut off here as if it had reached the time limit")
            raise RuntimeError(f"timeout: the agent was stopped after {cfg.AGENT_TIMEOUT_S:g} s")
        if outcome == "budget":
            job.update(agent_result="error_max_budget_usd", cost_usd=cfg.AGENT_BUDGET_USD)
            self._log(job, "[replay] simulated outcome: the session ends here as if the budget had been used up")
            raise RuntimeError(f"the agent used up its budget of ${cfg.AGENT_BUDGET_USD:g} and left no build.sh")
        if rec["kind"] == "session":
            for f in os.listdir(sdir): shutil.copy2(os.path.join(sdir, f), job["dir"])
        else: self._copy_recorded(job, sdir, rec["name"])
        if outcome == "wrong_program":                                        # the recorded program, made to lose the last row of every result
            binary = os.path.join(job["dir"], PROGRAM)
            os.replace(binary, binary + ".recorded")
            open(binary, "w").write(f'#!/bin/sh\n"$(dirname "$0")/{PROGRAM}.recorded" "$@" | sed \'$d\'\n')
            os.chmod(binary, 0o755)
            self._log(job, "[replay] simulated outcome: the recorded program is wrapped so that it drops the last row of every result; the validation that follows is real")
        return info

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
        return self._build(job, d, info, rc)

    def _run_mini(self, job, t):
        """The same job with the open-source harness mini-SWE-agent: same prompt, directory, budget and time limit; the
        build and the validation that follow are the same code as for Claude Code."""
        d, info = job["dir"], {}
        self.prepare_dir(job, t)
        cmd = [cfg.MINI_PY, cfg.MINI_RUN, "--dir", d, "--model", cfg.MINI_MODEL, "--budget", f"{cfg.AGENT_BUDGET_USD:g}",
               "--wall", f"{int(cfg.AGENT_TIMEOUT_S)}"] + (["--dry"] if cfg.MINI_DRY else [])
        self._log(job, f"[runtime] mini-swe-agent ({os.path.basename(cfg.MINI_RUN)}) --model {cfg.MINI_MODEL if not cfg.MINI_DRY else 'dry'} "
                       f"--budget {cfg.AGENT_BUDGET_USD:g} (cwd {d})")
        proc = subprocess.Popen(cmd, cwd=d, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                text=True, errors="replace", start_new_session=True)
        timed_out = threading.Event()
        def expire():
            timed_out.set()
            try: os.killpg(proc.pid, signal.SIGKILL)
            except OSError: pass
        timer = threading.Timer(cfg.AGENT_TIMEOUT_S + 120, expire); timer.start()   # the harness has its own wall limit
        try:
            for line in proc.stdout:
                try: ev = json.loads(line)
                except ValueError: self._log(job, line.rstrip()); continue
                if "step" in ev:
                    self._log(job, f"[mini {ev['step']}] $ {ev['command'][:400]}  (exit {ev['returncode']}, ${ev['cost']:.2f})")
                    if ev.get("output"): self._log(job, "    " + ev["output"][:300].replace("\n", "\n    "))
                elif "result" in ev:
                    u = ev.get("tokens") or {}
                    tok = sum(u.get(k, 0) for k in ("prompt_tokens", "completion_tokens")) or None
                    info.update(result=ev["result"], cost_usd=ev.get("cost_usd"), tokens=tok, turns=ev.get("api_calls"),
                                agent_seconds=ev.get("agent_seconds"), models=[ev.get("model")], harness=ev.get("harness"), usage=u)
                    job.update(turns=info["turns"], agent_result=info["result"], agent_seconds=info["agent_seconds"],
                               cost_usd=info["cost_usd"], tokens=info["tokens"], models=info["models"], harness=info["harness"])
                    self._log(job, f"[result] {ev['result']}: {ev.get('api_calls')} calls, {tok or 0:,} tokens, ${ev.get('cost_usd') or 0:.2f}")
            rc = proc.wait()
        finally:
            timer.cancel()
        if timed_out.is_set(): raise RuntimeError(f"timeout: the agent was stopped after {cfg.AGENT_TIMEOUT_S + 120:g} s")
        if (info.get("result") or "") == "LimitsExceeded" and not os.path.isfile(f"{d}/build.sh"):
            raise RuntimeError(f"the agent used up its budget of ${cfg.AGENT_BUDGET_USD:g} and left no build.sh")
        return self._build(job, d, info, rc)

    def _build(self, job, d, info, rc):
        self._log(job, f"[runtime] agent process ended with exit code {rc}; building with ./build.sh")
        if not os.path.isfile(f"{d}/build.sh"):
            if (info.get("result") or "").startswith("error_max_budget"):
                raise RuntimeError(f"the agent used up its budget of ${cfg.AGENT_BUDGET_USD:g} and left no build.sh")
            raise RuntimeError(f"the agent left no build.sh (agent exit code {rc})")
        job["status"] = "building"
        try: b = subprocess.run(["sh", "build.sh"], cwd=d, capture_output=True, text=True, errors="replace", timeout=900)
        except subprocess.TimeoutExpired: raise RuntimeError("build error: build.sh did not finish in 900 s")
        if b.returncode != 0: raise RuntimeError(f"build error (exit {b.returncode}): {(b.stderr or b.stdout).strip()[-400:]}")
        return info

    def import_existing(self):
        """Start-up: validate the agent-written programs that exist and cache them as tier `optimized`; restore the
        status of templates whose programs are already cached. A missing or unreadable binary is skipped, and so is a
        family whose development dataset is unavailable: those templates stay on the reference engine."""
        for t in self.templates.all():
            try:
                binary = f"{cfg.FAMILIES[t.family]['param_dir']}/agents/{t.builtin}/{t.builtin}" if t.builtin else None
                have = self.cache.get(t.id, "optimized")
                if binary and os.access(binary, os.R_OK | os.X_OK) and cfg.dataset_status(cfg.family_dev(t.family))[0] \
                        and not (have and (have["origin"] != "import" or (have["sha256"] == sha256(binary) and have.get("recorded")))):
                    self._process(self._new_job(t, "import", "import"))
                elif self.cache.best(t.id) and t.status == "reference-only":
                    t.set_status(self.cache.best(t.id)["tier"], "found in the program cache")
            except Exception as e:             # one unreadable program must not keep the runtime from becoming ready
                print(f"import of {t.name} skipped: {e}", file=sys.stderr, flush=True)
        self.ready = True


def job_cli(mode, job_dir, argv):
    """oracle.py / check.py of a job directory.  oracle: <p1> .. <pn>   check: <output_file | -> <p1> .. <pn>"""
    from .executor import Reference
    from .validator import compare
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
