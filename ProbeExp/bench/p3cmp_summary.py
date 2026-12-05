#!/usr/bin/env python3
"""Claude Code against mini-SWE-agent on the unseen pump-telemetry workload, same model (Claude Opus 5.5), same task,
same runtime, same budget. Reads results/p3cmp_gen.json (p3cmp_merge.py), the two timing files of p3_bench.py
(DuckDB 2.0.1 on the database file written by 1.5.3 and on the one rewritten by 2.0.1; the faster per template is the
reference, as in summary_r5.py) and the correctness file of the mini programs.
   python3 bench/p3cmp_summary.py  ->  results/p3cmp_summary.json and a table on stdout"""
import json, math, os, statistics as st

X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
J = lambda f: json.load(open(f"{X}/results/{f}"))
gm = lambda xs: math.exp(sum(math.log(x) for x in xs) / len(xs))
PRICE = 2.0 / 3600                                        # machine dollars per second, as in the paper
import sys
TAG = sys.argv[1] if len(sys.argv) > 1 else "p3cmp"          # p3cmp: 6 random sets; p3cmp8: 8, the sets of round 5
gen = J("p3cmp_gen.json")
tf = {"v2": J(f"{TAG}_time_s10_v2file.json"), "orig": J(f"{TAG}_time_s10_origfile.json")}
Q = ["u1", "u2", "u3", "u4", "u5"]


def geo(f, q, key):
    sets = [x for x in tf[f]["templates"][q]["sets"] if x.get("t") and not x["default"] and key in x["t"]]
    return gm([x["t"][key] for x in sets]) if sets else None


out = {"model": "claude-opus-5-5", "duckdb": tf["v2"].get("duckdb"), "loadavg": [tf[f].get("loadavg_start") for f in tf], "harness": {}}
for h in ("cc", "mini"):
    runs = [r for r in gen["runs"] if r["harness"] == h]
    jq = [j for r in runs for j in r["jobs"] if j["stage"] == "quick"]
    jo = [j for r in runs for j in r["jobs"] if j["stage"] == "optimize"]
    H = out["harness"][h] = {"quick_runs": len(jq), "quick_validated": sum(j["status"] == "done" for j in jq),
                             "opt_runs": len(jo), "opt_validated": sum(j["status"] == "done" for j in jo),
                             "quick_s": sorted(j["seconds"] for j in jq), "quick_usd": sorted(j["cost_usd"] or 0 for j in jq),
                             "opt_s": sorted(j["seconds"] for j in jo), "opt_usd": sorted(j["cost_usd"] or 0 for j in jo),
                             "total_usd": round(sum((j["cost_usd"] or 0) for j in jq + jo), 2), "templates": {}}
    for q in Q:
        e = H["templates"][q] = {}
        rq = [r for r in runs if r["template"] == q]
        for th in (32, 1):
            d = min(geo(f, q, f"duck@{th}") for f in tf)
            e[f"duck_ms@{th}"] = d * 1000
            quick = [gm([geo(f, q, f"{r['run']}/quick@{th}") for f in tf]) for r in rq if geo("v2", q, f"{r['run']}/quick@{th}")]
            opt = [gm([geo(f, q, f"{r['run']}/optimized@{th}") for f in tf]) for r in rq if geo("v2", q, f"{r['run']}/optimized@{th}")]
            e[f"quick_x@{th}"] = sorted(d / x for x in quick); e[f"opt_x@{th}"] = d / opt[0] if opt else None
            if th == 32: e["quick_ms"] = sorted(x * 1000 for x in quick); e["opt_ms"] = opt[0] * 1000 if opt else None
        sq = [j for r in rq for j in r["jobs"] if j["stage"] == "quick" and j["status"] == "done"]
        so = [j for r in rq for j in r["jobs"] if j["stage"] == "optimize" and j["status"] == "done"]
        d, a_q = e["duck_ms@32"] / 1000, st.median(e["quick_ms"]) / 1000 if e["quick_ms"] else None
        tq, cq = st.median(j["seconds"] for j in sq), st.median(j["cost_usd"] for j in sq)
        e["be_time_quick"] = tq / (d - a_q) if a_q and d > a_q else None
        e["be_usd_quick"] = cq / ((d - a_q) * PRICE) if a_q and d > a_q else None
        if so and e["opt_ms"]:
            a_o = e["opt_ms"] / 1000
            e["be_time_total"] = (tq + so[0]["seconds"]) / (d - a_o) if d > a_o else None
            e["be_usd_total"] = (cq + so[0]["cost_usd"]) / ((d - a_o) * PRICE) if d > a_o else None
    H["geo"] = {f"quick@{th}": gm([st.median(H["templates"][q][f"quick_x@{th}"]) for q in Q]) for th in (32, 1)}
    H["geo"].update({f"opt@{th}": gm([H["templates"][q][f"opt_x@{th}"] for q in Q]) for th in (32, 1)})
    H["exact_in_timing"] = all(all(x["ok"].get(k, True) for k in x["ok"] if k.startswith(h + "_")) for f in tf.values()
                               for q in Q for x in f["templates"][q]["sets"] if x.get("t"))
if os.path.exists(f"{X}/results/p3o_correct.json"):
    c = J("p3o_correct.json"); runs = [x for x in c["runs"] if "run" in x]
    out["mini_correct"] = {"runs": len(runs), "exact": sum(x["verdict"] == "EXACT" for x in runs), "refused": sum(x["verdict"] == "REFUSED" for x in runs),
                           "wrong_or_crash": sum(x["verdict"] in ("WRONG", "CRASH") for x in runs), "stores": len(c["counts"]), "programs": c["programs"]}
out["timing_files"] = TAG; out["random_sets"] = len([x for x in tf["v2"]["templates"]["u1"]["sets"] if x.get("t") and not x["default"]])
json.dump(out, open(f"{X}/results/{TAG}_summary.json", "w"), indent=1)

f2 = lambda x: "-" if x is None else f"{x:.2f}"
for h, H in out["harness"].items():
    print(f"== {h}: first stage {H['quick_validated']}/{H['quick_runs']} validated, {min(H['quick_s']):.0f}-{max(H['quick_s']):.0f} s, "
          f"${min(H['quick_usd']):.2f}-{max(H['quick_usd']):.2f}; optimize {H['opt_validated']}/{H['opt_runs']}, "
          f"{min(H['opt_s']):.0f}-{max(H['opt_s']):.0f} s, ${min(H['opt_usd']):.2f}-{max(H['opt_usd']):.2f}; total ${H['total_usd']}")
    print(f"   speed-up over DuckDB (geo over templates): first program {H['geo']['quick@32']:.2f}x at 32 thr, {H['geo']['quick@1']:.2f}x at 1; "
          f"optimized {H['geo']['opt@32']:.2f}x / {H['geo']['opt@1']:.2f}x; exact in timing runs: {H['exact_in_timing']}")
    for q in Q:
        e = H["templates"][q]
        bt = "never" if e["be_time_quick"] is None else f"{e['be_time_quick']:,.0f}"
        bu = "never" if e["be_usd_quick"] is None else f"{e['be_usd_quick']:,.0f}"
        print(f"   {q}: DuckDB {e['duck_ms@32']:.1f} ms; first {', '.join(f2(x) for x in e['quick_x@32'])}x; opt {f2(e['opt_x@32'])}x; "
              f"break-even of the first program: {bt} runs in time, {bu} in dollars")
if "mini_correct" in out: print("mini correctness:", out["mini_correct"])
