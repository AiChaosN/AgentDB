#!/usr/bin/env python3
"""P3: repeated, independent generation runs for the pump-telemetry templates through the AgentDB runtime.
   p3_generate.py [--reps 3] [--optimize-reps 1] [--workers 5] [--templates u1,u2,u3,u4,u5] [--budget 5]
Every (template, repetition) is one fresh runtime state with an empty program cache: the runtime starts a headless agent
session, builds what it leaves, verifies it on the development store and records time, cost and outcome.
Isolation (the host forbids user namespaces, so sessions cannot be sandboxed):
  - the runtime code runs from a snapshot outside the project;
  - material that would help or leak (earlier pump programs, the storage agent's sources, larger/shuffled data and
    their stores, expected results) is made unreadable (mode 000) for the duration;
  - each run directory has a random name and is moved out of the project as soon as it finishes;
  - sessions get no web tools; every tool call is kept in <run>/jobs/<id>/agent.log for the audit (p3_audit.py).
Output: results/p3_gen.json and the run directories in b3_pumps/p3_runs/<rN_uM>/."""
import argparse, concurrent.futures as cf, json, os, secrets, shutil, stat, subprocess, sys, time

X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
ROOT = os.path.dirname(X)
B3 = f"{X}/b3_pumps"
LOCK = [f"{B3}/q_agents", f"{B3}/e1_agent", f"{B3}/expected", f"{B3}/data/s10", f"{B3}/data/s1_shuf",
        f"{B3}/stores/agent_s10", f"{B3}/stores/agent_s1_shuf",
        # added 2026-11-26 for the open-harness runs: programs for these templates written since the first P3 runs
        f"{B3}/p3_runs", f"{B3}/param/agents", f"{ROOT}/demo/recorded", f"{ROOT}/demo/var"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--reps", type=int, default=3); ap.add_argument("--optimize-reps", type=int, default=1)
    ap.add_argument("--first-rep", type=int, default=1, help="run repetitions first-rep..reps (to continue a series in batches)")
    ap.add_argument("--workers", type=int, default=5); ap.add_argument("--templates", default="u1,u2,u3,u4,u5")
    ap.add_argument("--budget", default="5"); ap.add_argument("--model", default="opus"); ap.add_argument("--scratch", required=True)
    ap.add_argument("--backend", default="claude", choices=["claude", "mini"], help="mini: the open-source harness mini-SWE-agent, model by API")
    ap.add_argument("--out")
    a = ap.parse_args()
    tag = "p3" if a.backend == "claude" else "p3o"
    a.out = a.out or f"{X}/results/{tag}_gen.json"
    runs_dir, park, snap = f"{B3}/{tag}_runs", f"{a.scratch}/park", f"{a.scratch}/runtime"
    for d in (runs_dir, park): os.makedirs(d, exist_ok=True)
    shutil.rmtree(snap, ignore_errors=True)
    shutil.copytree(f"{ROOT}/demo/agentdb", f"{snap}/agentdb", ignore=shutil.ignore_patterns("__pycache__"))
    if a.backend == "mini":            # read the API key now; the file is locked with the rest while sessions run
        keyfile = f"{ROOT}/.env.anthropic"
        for line in open(keyfile):
            if line.startswith("ANTHROPIC_API_KEY="): os.environ["ANTHROPIC_API_KEY"] = line.split("=", 1)[1].strip()
        LOCK.append(keyfile)
    modes = {}
    for d in LOCK:
        if os.path.exists(d): modes[d] = stat.S_IMODE(os.stat(d).st_mode)
    json.dump(modes, open(f"{a.scratch}/locked_modes.json", "w"))          # to restore by hand if this script dies
    tasks = [(r, q) for r in range(a.first_rep, a.reps + 1) for q in a.templates.split(",")]
    results, t_start = [], time.time()

    def one(task):
        r, q = task
        var = f"{runs_dir}/{secrets.token_hex(5)}"
        os.makedirs(var)
        env = dict(os.environ, AGENTDB_ROOT=ROOT, AGENTDB_VAR=var, AGENTDB_AGENT=a.backend, AGENTDB_MODEL=a.model,
                   **({"AGENTDB_MINI_MODEL": a.model} if a.backend == "mini" else {}),
                   AGENTDB_BUDGET_USD=a.budget, AGENTDB_TIMEOUT_S="2700",
                   AGENTDB_AUTO_OPTIMIZE="1" if r <= a.optimize_reps else "0")
        t0 = time.time()
        p = subprocess.run([sys.executable, "-m", "agentdb.compile_one", "--family", "pumps", "--template", q,
                            "--out", f"{var}/summary.json"], cwd=snap, env=env, capture_output=True, text=True)
        try: s = json.load(open(f"{var}/summary.json"))
        except Exception: s = {"template": q, "status": "driver-error", "jobs": [], "stderr": p.stderr[-1500:]}
        s.update(rep=r, started=t0, finished=time.time(), run=f"r{r}_{q}")
        dest = f"{park}/r{r}_{q}"
        shutil.move(var, dest)                                               # out of sight of the sessions still running
        print(time.strftime("%H:%M:%S"), s["run"], s.get("status"), [(j["stage"], j["status"], j["seconds"], j["cost_usd"]) for j in s["jobs"]], flush=True)
        return s

    try:
        for d in modes: os.chmod(d, 0)
        with cf.ThreadPoolExecutor(a.workers) as ex:
            for s in ex.map(one, tasks): results.append(s)
    finally:
        for d, m in modes.items(): os.chmod(d, m)
        for name in sorted(os.listdir(park)):
            dest = f"{runs_dir}/{name}"
            if os.path.exists(dest): dest += f"_{int(time.time())}"
            shutil.move(f"{park}/{name}", dest)
        for s in results:
            old = s.get("var")
            for j in s["jobs"]:
                if old and j.get("dir"): j["dir"] = j["dir"].replace(old, f"{runs_dir}/{s['run']}")
            s["var"] = f"{runs_dir}/{s['run']}"
        json.dump({"started": t_start, "finished": time.time(), "backend": a.backend, "model": a.model, "budget_usd": float(a.budget), "reps": a.reps,
                   "optimize_reps": a.optimize_reps, "workers": a.workers, "locked": list(modes), "runs": results},
                  open(a.out, "w"), indent=1)
        print("wrote", a.out, "total cost", round(sum((j["cost_usd"] or 0) for s in results for j in s["jobs"]), 2), flush=True)


if __name__ == "__main__":
    main()
