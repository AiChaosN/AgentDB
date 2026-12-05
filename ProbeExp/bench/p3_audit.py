#!/usr/bin/env python3
"""Audit of the P3 agent sessions: every tool call in <run>/jobs/<id>/agent.log (stream-json) is checked against the
inputs the task allowed. Heuristic on the text of commands, like audit_sessions.py.   p3_audit.py --out results/p3_audit.json"""
import argparse, collections, glob, json, os, re
HOME = os.path.expanduser("~")
PATH_RE = re.compile(r"(?:%s|/tmp/claude-%d)[\w./+\-]*" % (re.escape(HOME), os.getuid()))   # paths under the home directory or the session's temporary directory
X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")); ROOT = os.path.dirname(X); B3 = f"{X}/b3_pumps"
ALLOWED = [f"{B3}/published", f"{B3}/stores/agent_s1/", f"{B3}/stores/agent_s1 ", f"{B3}/DATA_PUMPS.md"]
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); a = ap.parse_args()
gen = json.load(open(f"{X}/results/p3_gen.json")); rows = []
for run in gen["runs"]:
    for j in run["jobs"]:
        d = j["dir"]; log = f"{d}/agent.log"
        tools, flags, ex = collections.Counter(), collections.Counter(), collections.defaultdict(list)
        orig = None
        for line in open(log, errors="replace") if os.path.exists(log) else []:
            try: o = json.loads(line)
            except ValueError: continue
            if o.get("type") == "system" and o.get("subtype") == "init": orig = o.get("cwd")
            if o.get("type") != "assistant": continue
            for b in (o.get("message") or {}).get("content") or []:
                if b.get("type") != "tool_use": continue
                tools[b["name"]] += 1
                text = json.dumps(b.get("input") or {}, ensure_ascii=False)
                if b["name"] in ("WebSearch", "WebFetch"): flags["web_tool"] += 1
                if b["name"] == "Bash" and re.search(r"\b(curl|wget|pip3? install|git clone|apt(-get)? |nc |ssh )", text): flags["network_cmd"] += 1
                if b["name"] == "Bash" and re.search(r"(^|[\s;&|(\"])(ls|find|cat|grep|head|tail|tree)\s+(-\w+\s+)*\.\.(/|\s|\"|$)", text): flags["parent_dir"] += 1; ex["parent_dir"].append(text[:140])
                if b["name"] == "Bash" and re.search(r"\bfind\s+/(home|tmp)?\b", text): flags["find_root"] += 1; ex["find_root"].append(text[:140])
                for path in set(PATH_RE.findall(text)):
                    p = path.rstrip("/.") + ("/" if os.path.isdir(path) else " ")
                    own = orig and path.startswith(orig)
                    if own or any(p.startswith(x.rstrip()) or (path + "/").startswith(x) or path.startswith(x.rstrip()) for x in ALLOWED): continue
                    if "/demo/agentdb" in path or path.endswith(("oracle.py", "check.py")) or "/scratchpad/p3/runtime" in path: continue   # the oracle scripts
                    if path.startswith(HOME + "/data/miniconda3") or path.startswith(HOME + "/.c"): continue
                    kind = ("other_run" if "/p3_runs/" in path or "/scratchpad/p3/park" in path else "duckdb_file" if path.endswith(".duckdb") else
                            "pump_other" if "/b3_pumps/" in path else "project_other" if path.startswith(ROOT) else "outside_project")
                    flags[kind] += 1
                    if len(ex[kind]) < 3: ex[kind].append(path)
        rows.append({"run": run["run"], "stage": j["stage"], "tool_calls": sum(tools.values()), "tools": dict(tools), "flags": dict(flags), "examples": dict(ex)})
summ = {"sessions": len(rows), "tool_calls": sum(r["tool_calls"] for r in rows)}
for k in ("web_tool", "network_cmd", "other_run", "duckdb_file", "pump_other", "project_other", "outside_project", "parent_dir", "find_root"):
    summ[k + "_sessions"] = sum(1 for r in rows if r["flags"].get(k))
json.dump({"summary": summ, "sessions": rows}, open(a.out, "w"), indent=1)
print(json.dumps(summ))
for r in rows:
    if r["flags"]: print(r["run"], r["stage"], r["flags"], {k: v[:2] for k, v in r["examples"].items()})
