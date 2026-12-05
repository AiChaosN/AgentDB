#!/usr/bin/env python3
"""Merge the pump-telemetry generation runs of two harnesses into one gen file, so that p3_bench.py times all their
programs in the same session: Claude Code (results/p3_gen.json, run names prefixed cc_) and mini-SWE-agent
(results/p3o_gen_r1.json + p3o_gen_r23.json, prefixed mini_). Same model (Claude Opus 5.5), same task, same runtime.
   p3cmp_merge.py --out results/p3cmp_gen.json"""
import argparse, json, os
X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
ap = argparse.ArgumentParser(); ap.add_argument("--out", default=f"{X}/results/p3cmp_gen.json"); a = ap.parse_args()
runs = []
for prefix, files in (("cc_", ["p3_gen.json"]), ("mini_", ["p3o_gen_r1.json", "p3o_gen_r23.json"])):
    for f in files:
        p = f"{X}/results/{f}"
        if not os.path.exists(p): print("missing", f); continue
        for r in json.load(open(p))["runs"]:
            r = dict(r, run=prefix + r["run"], harness=prefix.rstrip("_")); runs.append(r)
json.dump({"runs": runs, "note": "merged by p3cmp_merge.py"}, open(a.out, "w"), indent=1)
print(len(runs), "runs ->", a.out)
