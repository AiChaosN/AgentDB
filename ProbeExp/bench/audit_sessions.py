#!/usr/bin/env python3
"""Audit what the experiment agents touched (rounds 2-4): every tool call of every sub-agent session is read from the
session transcripts and each project path it names is classified. Heuristic (paths are found by pattern in commands),
so it can miss a path built at run time; it cannot report a path that was not named.
   audit_sessions.py <subagents_dir> --out results/audit_sessions.json"""
import argparse, collections, glob, json, os, re

P = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))      # the project root
OWN = [(r"E1 storage", "ProbeExp/e1_ingest/agent"), (r"E2 query agent (q\d+)", "ProbeExp/e2_query/agents/{}"),
       (r"E3 transaction", "ProbeExp/e3_txn/agent"), (r"B1 first-correct (q\d+)", "ProbeExp/e2fast/agents/{}"),
       (r"B3 storage", "ProbeExp/b3_pumps/e1_agent"), (r"B3 query agent (u\d)", "ProbeExp/b3_pumps/q_agents/{}"),
       (r"P1 param query agent (q\d+)", "ProbeExp/param/agents/{}"), (r"P2 second-model param agent (q\d+)", "ProbeExp/param_m2/agents/{}"),
       (r"B4 storage", "ProbeExp/b4_hits/e1_agent"), (r"B4 query agent (h\d)", "ProbeExp/b4_hits/q_agents/{}"),
       (r"M1 incremental", "ProbeExp/maint/agent")]
AGENT_DIRS = re.compile(r"(ProbeExp/(e2_query|e2fast|param|param_m2)/agents/q\d+|ProbeExp/b[34]_\w+/q_agents/\w+|ProbeExp/\w+/e1_agent|"
                        r"ProbeExp/e1_ingest/agent|ProbeExp/e3_txn/agent|ProbeExp/maint/agent|pilot/agents/\w+)")
BIG = re.compile(r"(agent_sf(3|10)|/sf(3|10)\b|sf1_shuf|agent_s10|/s10\b|s1_shuf|agent_h10|/h10\b|h1_shuf|/adv/|sf2_fresh)")


def classify(path, own):
    rel = path[len(P) + 1:] if path.startswith(P + "/") else path
    if own and (rel == own or rel.startswith(own + "/")): return "own"
    if BIG.search(rel): return "larger_or_test_data"
    m = AGENT_DIRS.search(rel)
    if m and not (own and m.group(1) == own): return "other_agent_dir"
    if re.search(r"(^|/)results(/|$)", rel): return "results"
    if re.search(r"(^|/)expected(/|$)", rel): return "expected_outputs"
    return "inputs_or_other"


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("dir"); ap.add_argument("--out", required=True); a = ap.parse_args()
    rows = []
    for meta in sorted(glob.glob(a.dir + "/*.meta.json")):
        desc = json.load(open(meta)).get("description", "")
        own = next((d.format(*m.groups()) for pat, d in OWN for m in [re.search(pat, desc)] if m), None)
        if own is None: continue                       # helper sessions (figures, reference search, demo build)
        tools, cats, web, net, examples = collections.Counter(), collections.Counter(), 0, 0, collections.defaultdict(list)
        model = None
        for line in open(meta[:-10] + ".jsonl", errors="replace"):
            try: o = json.loads(line)
            except ValueError: continue
            m = o.get("message") or {}
            if o.get("type") != "assistant": continue
            model = m.get("model") or model
            for b in m.get("content") or []:
                if b.get("type") != "tool_use": continue
                tools[b["name"]] += 1
                if b["name"] in ("WebSearch", "WebFetch"): web += 1
                text = json.dumps(b.get("input") or {})
                if b["name"] == "Bash" and re.search(r"\b(curl|wget|pip3? install|git clone|apt(-get)? )", text): net += 1
                for path in set(re.findall(re.escape(P) + r"/[\w./+\-]*", text)):
                    c = classify(path.rstrip("/."), own); cats[c] += 1
                    if c not in ("own", "inputs_or_other") and len(examples[c]) < 4 and path not in examples[c]: examples[c].append(path[len(P) + 1:])
        rows.append({"session": desc, "model": model, "own_dir": own, "tool_calls": sum(tools.values()), "tools": dict(tools),
                     "web_tool_calls": web, "bash_network_or_install": net, "paths": dict(cats), "examples": dict(examples)})
    summ = {"sessions": len(rows), "with_web_tools": sum(r["web_tool_calls"] > 0 for r in rows),
            "with_bash_network": sum(r["bash_network_or_install"] > 0 for r in rows),
            "touched_other_agent_dir": sum(r["paths"].get("other_agent_dir", 0) > 0 for r in rows),
            "touched_larger_or_test_data": sum(r["paths"].get("larger_or_test_data", 0) > 0 for r in rows),
            "touched_results": sum(r["paths"].get("results", 0) > 0 for r in rows),
            "touched_expected_outputs": sum(r["paths"].get("expected_outputs", 0) > 0 for r in rows)}
    json.dump({"summary": summ, "sessions": rows}, open(a.out, "w"), indent=1)
    print(json.dumps(summ, indent=1))
    for r in rows:
        flags = {k: v for k, v in r["paths"].items() if k not in ("own", "inputs_or_other")}
        print(f"{r['session'][:38]:38s} {r['model'][-9:]:9s} calls={r['tool_calls']:3d} web={r['web_tool_calls']} net={r['bash_network_or_install']} {flags} {dict(list(r['examples'].items())[:2]) if flags else ''}"[:300])


if __name__ == "__main__":
    main()
