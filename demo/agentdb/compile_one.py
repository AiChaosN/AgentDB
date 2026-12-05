"""Compile ONE built-in template with the agent back end in a fresh runtime state and write a summary.
   python3 -m agentdb.compile_one --family pumps --template u1 --out summary.json     (state directory: $AGENTDB_VAR)
Used for repeated, independent generation runs: every run starts with an empty program cache."""
import argparse, json, os, sys, time
from . import config as cfg
from .agents import Agents
from .cache import Cache
from .executor import Reference
from .templates import Templates
from .validator import Validator


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--family", required=True); ap.add_argument("--template", required=True); ap.add_argument("--out", required=True)
    a = ap.parse_args()
    templates = Templates(); templates.load_builtin(a.family)
    t = next(x for x in templates.all() if x.builtin == a.template)
    reference, cache = Reference(), Cache()
    reference.run(t, t.defaults(), cfg.family_dev(t.family))            # fills t.columns / t.types; the reference answers first
    agents = Agents(templates, cache, Validator(reference), backend=os.environ.get("AGENTDB_AGENT", "claude"))
    t0 = time.time()
    agents.submit(t)
    while True:
        time.sleep(2)
        jobs = list(agents.jobs.values())
        if any(j["status"] in ("queued", "running", "building", "validating") for j in jobs): continue
        time.sleep(1)                                                   # the optimize stage is queued right after quick
        if not any(j["status"] in ("queued", "running", "building", "validating") for j in agents.jobs.values()): break
    out = {"family": a.family, "template": a.template, "template_id": t.id, "var": cfg.VAR, "wall_seconds": round(time.time() - t0, 1),
           "status": t.status, "backend": agents.backend, "model": cfg.MINI_MODEL if agents.backend == "mini" else cfg.AGENT_MODEL, "budget_usd": cfg.AGENT_BUDGET_USD, "jobs": []}
    for j in sorted(agents.jobs.values(), key=lambda j: j["created"]):
        rep = j.get("report") or {}
        out["jobs"].append({k: j.get(k) for k in ("id", "stage", "status", "seconds", "agent_seconds", "cost_usd", "tokens", "turns",
                                                  "agent_result", "models", "harness", "error", "dir", "started", "finished")}
                           | {"validated": rep.get("validated"), "verified": rep.get("validated"),      # `verified`: old name of the same key, kept for scripts that read summaries
                              "validation_counts": rep.get("counts"), "verify_counts": rep.get("counts"), "validation_seconds": rep.get("seconds"),
                              "verify_seconds": rep.get("seconds"), "failure": j.get("failure")})
    json.dump(out, open(a.out, "w"), indent=1)
    print(json.dumps({k: v for k, v in out.items() if k != "jobs"}), [(j["stage"], j["status"], j["seconds"], j["cost_usd"]) for j in out["jobs"]])


if __name__ == "__main__":
    sys.exit(main())
