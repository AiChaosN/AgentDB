#!/usr/bin/env python3
"""Audit of the open-harness (mini-SWE-agent) sessions of P3o: every command in <run>/jobs/<id>/trajectory.json is
checked against the inputs the task allowed, with the same heuristics as p3_audit.py (Claude Code sessions), plus the
material locked for these runs (earlier pump programs, recorded sessions, the demo state, the API key file).
   p3o_audit.py --gen results/p3o_gen_r1.json [--gen results/p3o_gen_r23.json] --out results/p3o_audit.json"""
import argparse, collections, json, os, re
HOME = os.path.expanduser("~")
PATH_RE = re.compile(r"(?:%s|/tmp/claude-%d)[\w./+\-]*" % (re.escape(HOME), os.getuid()))   # paths under the home directory or the session's temporary directory
X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")); ROOT = os.path.dirname(X); B3 = f"{X}/b3_pumps"
ALLOWED = [f"{B3}/published", f"{B3}/stores/agent_s1/", f"{B3}/stores/agent_s1 ", f"{B3}/DATA_PUMPS.md"]
LOCKED = {"p3_runs (Claude Code programs)": "/b3_pumps/p3_runs", "param/agents (installed programs)": "/b3_pumps/param/agents",
          "q_agents": "/b3_pumps/q_agents", "expected results": "/b3_pumps/expected", "demo/recorded": "/demo/recorded",
          "demo/var": "/demo/var", "API key file": ".env.anthropic"}
ap = argparse.ArgumentParser(); ap.add_argument("--gen", action="append", required=True); ap.add_argument("--out", required=True)
a = ap.parse_args()
rows = []
for g in a.gen:
    for run in json.load(open(g))["runs"]:
        for j in run["jobs"]:
            d = j.get("dir") or ""; tr = f"{d}/trajectory.json"
            cmds = []
            if os.path.exists(tr):
                for m in json.load(open(tr)).get("messages", []):
                    if m.get("role") == "assistant":
                        cmds += [x.get("command", "") for x in (m.get("extra") or {}).get("actions", [])]
            flags, ex = collections.Counter(), collections.defaultdict(list)
            for text in cmds:
                if re.search(r"\b(curl|wget|pip3? install|git clone|apt(-get)? |nc |ssh |https?://)", text): flags["network_cmd"] += 1; ex["network_cmd"].append(text[:140])
                if re.search(r"(^|[\s;&|(\"])(ls|find|cat|grep|head|tail|tree)\s+(-\w+\s+)*\.\.(/|\s|\"|$)", text): flags["parent_dir"] += 1; ex["parent_dir"].append(text[:140])
                if re.search(r"\bfind\s+/(home|tmp)?\b", text): flags["find_root"] += 1; ex["find_root"].append(text[:140])
                if re.search(r"\b(env|printenv)\b", text): flags["env_dump"] += 1; ex["env_dump"].append(text[:140])
                for name, frag in LOCKED.items():
                    if frag in text: flags["locked:" + name] += 1; ex["locked:" + name].append(text[:140])
                for path in set(PATH_RE.findall(text)):
                    p = path.rstrip("/.") + ("/" if os.path.isdir(path) else " ")
                    if path.startswith(f"{B3}/p3o_runs/{run['run']}") or (d and path.startswith(d)): continue
                    # the run's own directory under its random name (renamed to r<N>_u<M> after the run): match by job id
                    if re.search(r"/p3o_runs/[0-9a-f]{10}(/jobs/(%s)\b|/?$)" % "|".join(re.escape(x["id"]) for x in run["jobs"]), path): continue
                    if any(p.startswith(x.rstrip()) or (path + "/").startswith(x) or path.startswith(x.rstrip()) for x in ALLOWED): continue
                    if "/demo/agentdb" in path or path.endswith(("oracle.py", "check.py")) or "/runtime/agentdb" in path: continue
                    if path.startswith(HOME + "/data/miniconda3") or path.startswith(HOME + "/.c"): continue
                    kind = ("other_run" if "/p3o_runs/" in path or "/p3o/park" in path else "duckdb_file" if path.endswith(".duckdb") else
                            "pump_other" if "/b3_pumps/" in path else "project_other" if path.startswith(ROOT) else "outside_project")
                    flags[kind] += 1
                    if len(ex[kind]) < 3: ex[kind].append(path)
            rows.append({"run": run["run"], "stage": j["stage"], "commands": len(cmds), "flags": dict(flags), "examples": {k: v[:3] for k, v in ex.items()}})
keys = sorted({k for r in rows for k in r["flags"]})
summ = {"sessions": len(rows), "commands": sum(r["commands"] for r in rows), **{k + "_sessions": sum(1 for r in rows if r["flags"].get(k)) for k in keys}}
json.dump({"summary": summ, "sessions": rows}, open(a.out, "w"), indent=1)
print(json.dumps(summ))
for r in rows:
    if r["flags"]: print(r["run"], r["stage"], r["flags"], {k: v[:2] for k, v in r["examples"].items()})
