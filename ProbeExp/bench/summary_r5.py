#!/usr/bin/env python3
"""Round 5: every number the paper used at that point, computed from the result files -> results/summary_r5.json
DuckDB = release 2.0.1; per template its time is the smaller of two measurements: on the database file as originally
written (by 1.5.3) and on the file rewritten by 2.0.1 itself. Agent programs: whole-process wall time.
Aggregation: per template the geometric mean over the non-default parameter sets, then the geometric mean over templates."""
import json, math, os, statistics as st
R = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "results")
J = lambda n: json.load(open(os.path.join(R, n)))
gm = lambda xs: math.exp(sum(map(math.log, xs)) / len(xs))
S = {"machine_usd_per_hour": 2.0}
price = S["machine_usd_per_hour"] / 3600

# ---- pumps (P3) ---------------------------------------------------------------------------------------------------------
gen = J("p3_gen.json"); P = {}
tfiles = {"v2": J("p3_time_s10_v2file.json"), "orig": J("p3_time_s10_origfile.json"), "d153": J("p3_time_s10_duck153.json")}
for q in ["u1", "u2", "u3", "u4", "u5"]:
    e = P[q] = {}
    for th in (32, 1):
        def geo(f, key):
            sets = [x for x in tfiles[f]["templates"][q]["sets"] if x.get("t") and not x["default"]]
            return gm([x["t"][key] for x in sets])
        d = min(geo("v2", f"duck@{th}"), geo("orig", f"duck@{th}")); e[f"duck_ms@{th}"] = d * 1000
        e[f"duck153_ms@{th}"] = geo("d153", f"duck@{th}") * 1000
        keys = [k for k in tfiles["orig"]["templates"][q]["sets"][0]["t"] if "/" in k and k.endswith(f"@{th}")]
        quick = sorted(gm([geo(f, k) for f in ("v2", "orig")]) for k in keys if "/quick" in k)
        opt = [gm([geo(f, k) for f in ("v2", "orig")]) for k in keys if "/optimized" in k]
        e[f"quick_ms@{th}"] = [x * 1000 for x in quick]; e[f"opt_ms@{th}"] = opt[0] * 1000
        e[f"quick_x@{th}"] = [d / x for x in quick][::-1]; e[f"opt_x@{th}"] = d / opt[0]
    sets = [x for x in tfiles["orig"]["templates"][q]["sets"] if x.get("t")]
    e["sets"] = len(sets); e["empty_sets"] = sum(x.get("rows") == 0 for x in sets)
    e["all_exact"] = all(all(x["ok"].values()) for f in tfiles.values() for x in f["templates"][q]["sets"] if x.get("t"))
    jq = [j for r in gen["runs"] if r["template"] == q for j in r["jobs"] if j["stage"] == "quick"]
    jo = [j for r in gen["runs"] if r["template"] == q for j in r["jobs"] if j["stage"] == "optimize"]
    e["quick_s"] = sorted(j["seconds"] for j in jq); e["quick_usd"] = sorted(j["cost_usd"] for j in jq)
    e["opt_s"] = jo[0]["seconds"]; e["opt_usd"] = jo[0]["cost_usd"]
    d, a_q, a_o = e["duck_ms@32"] / 1000, st.median(e["quick_ms@32"]) / 1000, e["opt_ms@32"] / 1000
    tq, cq = st.median(e["quick_s"]), st.median(e["quick_usd"])
    e["be_time_quick"] = tq / (d - a_q) if d > a_q else None; e["be_usd_quick"] = cq / ((d - a_q) * price) if d > a_q else None
    e["be_time_total"] = (tq + e["opt_s"]) / (d - a_o); e["be_usd_total"] = (cq + e["opt_usd"]) / ((d - a_o) * price)
S["pumps"] = P
S["pumps_geo"] = {f"{tier}@{th}": gm([st.median(P[q][f"quick_x@{th}"]) if tier == "quick" else P[q][f"opt_x@{th}"] for q in P]) for tier in ("quick", "opt") for th in (32, 1)}
S["pumps_geo"]["opt@32_duck153"] = gm([P[q]["duck153_ms@32"] / P[q]["opt_ms@32"] for q in P])
allq = [j for r in gen["runs"] for j in r["jobs"] if j["stage"] == "quick"]; allo = [j for r in gen["runs"] for j in r["jobs"] if j["stage"] == "optimize"]
S["pumps_gen"] = {"quick_runs": len(allq), "quick_validated": sum(j["status"] == "done" for j in allq), "quick_s": [min(j["seconds"] for j in allq), st.median(j["seconds"] for j in allq), max(j["seconds"] for j in allq)],
                  "quick_usd": [min(j["cost_usd"] for j in allq), st.median(j["cost_usd"] for j in allq), max(j["cost_usd"] for j in allq)],
                  "opt_runs": len(allo), "opt_validated": sum(j["status"] == "done" for j in allo), "opt_s": [min(j["seconds"] for j in allo), max(j["seconds"] for j in allo)],
                  "opt_usd": [min(j["cost_usd"] for j in allo), max(j["cost_usd"] for j in allo)], "total_usd": sum(j["cost_usd"] for j in allq + allo)}
c = J("p3_correct.json"); runs = [x for x in c["runs"] if "run" in x]
S["pumps_correct"] = {"runs": len(runs), "exact": sum(x["verdict"] == "EXACT" for x in runs), "refused": sum(x["verdict"] == "REFUSED" for x in runs),
                      "wrong_or_crash": sum(x["verdict"] in ("WRONG", "CRASH") for x in runs), "stores": len(c["counts"]), "programs": c["programs"],
                      "some_general_path": sum(1 for x in runs if "general" in x["paths"].values()), "nonempty_result": sum(1 for x in runs if x["rows"] > 0)}

# ---- TPC-H ----------------------------------------------------------------------------------------------------------------
Q = ["q01", "q06", "q03", "q09", "q18"]; T = {}
hy = [J("base_hyper_sf10.json")["runs"], J("base_hyper_sf10_nn.json")["runs"]]
for th in (32, 1):
    A, B = J(f"p1c_sf10_t{th}.json")["runs"], J(f"p1d_sf10_t{th}.json")["runs"]
    for q in Q:
        e = T.setdefault(q, {})
        g = lambda runs, k: gm([x["t"][k] for x in runs[q][1:]])
        e[f"duck_ms@{th}"] = min(g(A, "duck_native"), g(B, "duck_native")) * 1000
        e[f"agent_ms@{th}"] = gm([g(A, "agent_param"), g(B, "agent_param")]) * 1000; e[f"m2_ms@{th}"] = gm([g(A, "agent_m2"), g(B, "agent_m2")]) * 1000
        e[f"x@{th}"] = e[f"duck_ms@{th}"] / e[f"agent_ms@{th}"]; e[f"m2_x@{th}"] = e[f"duck_ms@{th}"] / e[f"m2_ms@{th}"]
        # default parameter set: the denormalised DuckDB table and Hyper were measured for it only
        dn = min(A[q][0]["t"]["duck_native"], B[q][0]["t"]["duck_native"]); dw = min(A[q][0]["t"]["duck_wide"], B[q][0]["t"]["duck_wide"])
        ag = st.median([A[q][0]["t"]["agent_param"], B[q][0]["t"]["agent_param"]])
        e[f"default@{th}"] = {"duck_native_ms": dn * 1000, "duck_wide_ms": dw * 1000, "agent_ms": ag * 1000, "x_best_duck": min(dn, dw) / ag}
        if th == 32:
            h = min(hy[0][q]["median_ms"], hy[1][q]["median_ms"]); e["hyper_ms"] = h; e["x_hyper"] = h / (ag * 1000)
S["tpch"] = T
S["tpch_geo"] = {"x@32": gm([T[q]["x@32"] for q in Q]), "m2_x@32": gm([T[q]["m2_x@32"] for q in Q]), "x@1": gm([T[q]["x@1"] for q in Q]), "m2_x@1": gm([T[q]["m2_x@1"] for q in Q]),
                 "x_best_duck@32": gm([T[q]["default@32"]["x_best_duck"] for q in Q]), "x_hyper": gm([T[q]["x_hyper"] for q in Q]),
                 "range@32": [min(T[q]["x@32"] for q in Q), max(T[q]["x@32"] for q in Q)]}
old = J("p1b_sf10_t32_duck153.json")["runs"]
S["tpch_geo"]["x@32_duck153"] = gm([gm([x["t"]["duck_native"] for x in old[q][1:]]) / gm([x["t"]["agent_param"] for x in old[q][1:]]) for q in Q])

# ---- web logs --------------------------------------------------------------------------------------------------------------
H = {}
for th in (32, 1):
    A, B = J(f"b4c_h10_t{th}.json")["runs"], J(f"b4d_h10_t{th}.json")["runs"]
    for q in A:
        g = lambda runs, k: gm([x["t"][k] for x in (runs[q][1:] or runs[q])])
        e = H.setdefault(q, {}); e[f"duck_ms@{th}"] = min(g(A, "duck_native"), g(B, "duck_native")) * 1000
        e[f"agent_ms@{th}"] = gm([g(A, "agent"), g(B, "agent")]) * 1000; e[f"x@{th}"] = e[f"duck_ms@{th}"] / e[f"agent_ms@{th}"]
S["hits"] = H; S["hits_geo"] = {f"x@{th}": gm([H[q][f"x@{th}"] for q in H]) for th in (32, 1)}
S["hits_geo"]["range@32"] = [min(H[q]["x@32"] for q in H), max(H[q]["x@32"] for q in H)]

# ---- Q12 (live session of 2026-11-21: quick 435 s / $1.94, optimize +1013 s / $4.13) -----------------------------------------
qa, qb = J("q12_time_origfile.json"), J("q12_time_v2file.json")
d = min(qa["geo_ms@32"]["duck"], qb["geo_ms@32"]["duck"]) / 1000; qk = gm([qa["geo_ms@32"]["quick"], qb["geo_ms@32"]["quick"]]) / 1000; op = gm([qa["geo_ms@32"]["optimized"], qb["geo_ms@32"]["optimized"]]) / 1000
S["q12"] = {"duck_ms": d * 1000, "quick_ms": qk * 1000, "opt_ms": op * 1000, "quick_s": 435, "quick_usd": 1.94, "opt_s": 1013, "opt_usd": 4.13,
            "be_time_quick": 435 / (d - qk), "be_usd_quick": 1.94 / ((d - qk) * price), "be_time_opt_stage": 1013 / (qk - op), "be_usd_opt_stage": 4.13 / ((qk - op) * price),
            "first_answer_ratio": d / 435}
json.dump(S, open(os.path.join(R, "summary_r5.json"), "w"), indent=1)

f1 = lambda x: f"{x:.1f}"
print("PUMPS (60M readings), DuckDB 2.0.1, ms: template | duck@32 | quick (3 programs) | optimized | quick x | opt x || @1: duck, opt, opt x | gen quick s / $ | break-even quick time, $ ; total time, $")
for q, e in P.items():
    print(f" {q} | {e['duck_ms@32']:.2f} | {[round(x, 2) for x in e['quick_ms@32']]} | {e['opt_ms@32']:.2f} | {[round(x, 1) for x in e['quick_x@32']]} | {e['opt_x@32']:.1f} || {e['duck_ms@1']:.1f}, {e['opt_ms@1']:.2f}, {e['opt_x@1']:.1f} | "
          f"{[round(x) for x in e['quick_s']]} / {[round(x, 2) for x in e['quick_usd']]} | {e['be_time_quick'] and round(e['be_time_quick'])}, {e['be_usd_quick'] and round(e['be_usd_quick'])} ; {round(e['be_time_total'])}, {round(e['be_usd_total'])} | sets {e['sets']} empty {e['empty_sets']} exact {e['all_exact']}")
print(" geo:", {k: round(v, 2) for k, v in S["pumps_geo"].items()}); print(" gen:", {k: ([round(x, 2) for x in v] if isinstance(v, list) else round(v, 2)) for k, v in S["pumps_gen"].items()}); print(" correct:", S["pumps_correct"])
print("TPC-H SF10: q | duck@32 | agent | m2 | x | m2 x || default: native, wide, agent, x vs best duck | hyper, x || @1 duck, agent, x")
for q in Q:
    e = T[q]; dd = e["default@32"]
    print(f" {q} | {e['duck_ms@32']:.1f} | {e['agent_ms@32']:.2f} | {e['m2_ms@32']:.2f} | {e['x@32']:.1f} | {e['m2_x@32']:.1f} || {dd['duck_native_ms']:.1f}, {dd['duck_wide_ms']:.1f}, {dd['agent_ms']:.2f}, {dd['x_best_duck']:.1f} | {e['hyper_ms']:.1f}, {e['x_hyper']:.1f} || {e['duck_ms@1']:.0f}, {e['agent_ms@1']:.1f}, {e['x@1']:.1f}")
print(" geo:", {k: (round(v, 2) if not isinstance(v, list) else [round(x, 1) for x in v]) for k, v in S["tpch_geo"].items()})
print("WEB LOGS:", {q: (round(e['duck_ms@32'], 2), round(e['agent_ms@32'], 2), round(e['x@32'], 1), round(e['x@1'], 1)) for q, e in H.items()}, {k: (round(v, 2) if not isinstance(v, list) else [round(x, 1) for x in v]) for k, v in S["hits_geo"].items()})
print("Q12:", {k: round(v, 3) if v < 100 else round(v) for k, v in S["q12"].items()})
