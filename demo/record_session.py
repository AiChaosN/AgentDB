#!/usr/bin/env python3
"""Turn the job directories of a finished live compilation (`--agent claude`) into a recorded session for the replay
mode.   python3 record_session.py <name> --quick <job_dir> [--optimize <job_dir>] [--doc TEXT] [--out recorded/]
Writes <out>/<name>/session.json (template, parameters, and per stage: when it ran, how long, cost, tokens, and the
readable log lines with their time offsets) and <out>/<name>/<stage>/ (the program `query`, its sources and build.sh).
Only assistant text and tool names with their first argument are kept from the session's stream; nothing else."""
import argparse, datetime, json, os, shutil, sys

HERE = os.path.dirname(os.path.abspath(__file__))
KEEP = (".cpp", ".cc", ".h", ".hpp", ".sh")


def stage(job_dir):
    """-> (stage record, program files) from <job_dir>/agent.log (stream-json events) and the files the agent left."""
    lines, t0, last, res = [], None, 0.0, {}
    for ln in open(os.path.join(job_dir, "agent.log"), encoding="utf-8", errors="replace"):
        try: ev = json.loads(ln)
        except ValueError: continue
        if not isinstance(ev, dict): continue
        ts = ev.get("timestamp")
        if ts:
            t = datetime.datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()
            t0 = t if t0 is None else t0
            last = max(last, t - t0)
        if ev.get("type") == "assistant":
            for b in (ev.get("message") or {}).get("content") or []:
                if b.get("type") == "text":
                    lines += [[round(last, 2), x[:500]] for x in (b.get("text") or "").splitlines() if x.strip()]
                elif b.get("type") == "tool_use":
                    a = b.get("input") or {}
                    arg = next((str(a[k]) for k in ("command", "file_path", "pattern", "path", "description") if a.get(k)), "")
                    lines.append([round(last, 2), f"[tool] {b.get('name')} {' '.join(arg.split())[:160]}"])
        elif ev.get("type") == "result":
            u = ev.get("usage") or {}
            res = {"seconds": round((ev.get("duration_ms") or 0) / 1000, 1) or None, "cost_usd": ev.get("total_cost_usd"),
                   "tokens": sum(v for k, v in u.items() if k.endswith("_tokens") and isinstance(v, int)) or None,
                   "turns": ev.get("num_turns"), "result": ev.get("subtype"), "model": ", ".join(sorted((ev.get("modelUsage") or {}).keys()))}
            lines.append([round(last, 2), f"[result] {res['result']}: {res['turns']} turns, {res['tokens'] or 0:,} tokens, ${res['cost_usd'] or 0:.2f}"])
    if not os.path.isfile(os.path.join(job_dir, "query")): sys.exit(f"{job_dir}: no ./query")
    files = ["query"] + sorted(f for f in os.listdir(job_dir) if f.endswith(KEEP) and f not in ("check.py", "oracle.py"))
    return dict(res, started=t0, seconds=res.get("seconds") or round(last, 1), lines=lines), files


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("name"); ap.add_argument("--quick", required=True); ap.add_argument("--optimize")
    ap.add_argument("--doc", default=""); ap.add_argument("--out", default=os.path.join(HERE, "recorded"))
    a = ap.parse_args()
    spec = json.load(open(os.path.join(a.quick, "params.json")))
    out = os.path.join(a.out, a.name.lower())
    shutil.rmtree(out, ignore_errors=True); os.makedirs(out)
    session = {"name": a.name, "family": spec["family"], "sql": open(os.path.join(a.quick, "template.sql")).read(), "doc": a.doc or spec.get("doc", ""),
               "params": [{"default": p["default"], "doc": p.get("doc", "")} for p in spec["params"]],
               "source": "live compilation by this runtime with --agent claude", "stages": {}}
    for name, d in (("quick", a.quick), ("optimize", a.optimize)):
        if not d: continue
        session["stages"][name], files = stage(d)
        os.makedirs(os.path.join(out, name))
        for f in files: shutil.copy2(os.path.join(d, f), os.path.join(out, name, f))
    session["recorded"] = session["stages"]["quick"]["started"]
    json.dump(session, open(os.path.join(out, "session.json"), "w"), indent=1)
    print(out, {k: {x: v[x] for x in ("seconds", "cost_usd", "turns")} | {"lines": len(v["lines"])} for k, v in session["stages"].items()})


if __name__ == "__main__":
    main()
