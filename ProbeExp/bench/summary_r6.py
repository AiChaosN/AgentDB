#!/usr/bin/env python3
"""Round 6: the round-5 numbers over several timing sessions, and the open-harness comparison.
Timing on this shared machine varies between sessions (the same binaries and parameter sets differed by up to 1.6x
between 2026-11-23 and 2026-11-26), so every speed-up is reported as the median over sessions with its range.
  pumps : session r5 (p3_time_s10_{v2,orig}file.json, Claude Code programs only) and p3cmp8, p3cmp8b, p3cmp8c
          (Claude Code and mini-SWE-agent programs timed together); 8 random parameter sets + default, 32 and 1 threads;
          and the sessions of the tuned-DuckDB control (p3_tuned_s10_*.json, bench/p3_tuned.py: both harnesses, 32
          threads, DuckDB also on a denormalized table)
  TPC-H : session r5 (p1c, p1d) and e, g (p1e / p1ev2, p1g / p1gv2), parameterized programs of both models, 32 threads;
          1-thread, denormalised DuckDB and Hyper numbers are the round-5 ones (measured once)
In each session DuckDB's time is the faster of its two database files and a program's time is the geometric mean over
both runs, as in summary_r5.py.
   python3 bench/summary_r6.py   ->  results/summary_r6.json, paper/overleaf/numbers.tex"""
import json, math, os, statistics as st

X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
ROOT = os.path.dirname(X)
J = lambda f: json.load(open(f"{X}/results/{f}"))
def E(f):
    """the file exists and is complete (a timing file being written has no loadavg_end yet)"""
    p = f"{X}/results/{f}"
    if not os.path.exists(p): return False
    try: d = json.load(open(p))
    except ValueError: return False
    if "templates" in d: return all(q in d["templates"] for q in ("u1", "u2", "u3", "u4", "u5"))
    if "runs" in d: return all(q in d["runs"] for q in ("q01", "q06", "q03", "q09", "q18"))
    return True
gm = lambda xs: math.exp(sum(math.log(x) for x in xs) / len(xs))
med = st.median
PRICE = 2.0 / 3600
Q5 = ["u1", "u2", "u3", "u4", "u5"]; QT = ["q01", "q06", "q03", "q09", "q18"]
r5 = J("summary_r5.json")
out = {"note": __doc__.split("\n")[0], "machine_usd_per_hour": 2.0}

# ---- pumps ---------------------------------------------------------------------------------------------------------------
def pump_session(files, prefix):
    """-> {q: {duck@th, first@th: [ms per rep], opt@th: ms}} for programs whose run name starts with prefix"""
    tf = [J(f) for f in files]; res = {}
    for q in Q5:
        e = res[q] = {}
        for th in (32, 1):
            def g(f, key):
                xs = [x["t"][key] for x in f["templates"][q]["sets"] if x.get("t") and not x["default"] and key in x["t"]]
                return gm(xs) if xs else None
            e[f"duck@{th}"] = min(g(f, f"duck@{th}") for f in tf)
            keys = [k for k in tf[0]["templates"][q]["sets"][0]["t"] if k.startswith(prefix + "r") and k.endswith(f"@{th}")] \
                if prefix else [k for k in tf[0]["templates"][q]["sets"][0]["t"] if "/" in k and k.endswith(f"@{th}")]
            e[f"first@{th}"] = sorted(gm([g(f, k) for f in tf]) for k in keys if "/quick" in k)
            opt = [gm([g(f, k) for f in tf]) for k in keys if "/optimized" in k]
            e[f"opt@{th}"] = opt[0] if opt else None
    return res

def tuned_session(names, h):
    """A session of bench/p3_tuned.py in the shape of pump_session (32 threads only), plus DuckDB on the wide table
    (names: the files of one session; several would be merged by their median)."""
    ds = [J(n) for n in names]; res = {}
    for q in Q5:
        es = [d["templates"][q] for d in ds]
        res[q] = {"duck@32": med([e["duck_ms"] for e in es]) / 1000, "wide@32": med([e["wide_ms"] for e in es]) / 1000,
                  "first@32": [med([sorted(e[h]["first_ms"])[i] for e in es]) / 1000 for i in range(len(es[0][h]["first_ms"]))], "opt@32": med([e[h]["opt_ms"] for e in es]) / 1000}
    return res


sessions = {"cc": [], "mini": []}
if E("p3_time_s10_v2file.json"): sessions["cc"].append(("r5", pump_session(["p3_time_s10_v2file.json", "p3_time_s10_origfile.json"], "")))
for tag in ("p3cmp8", "p3cmp8b", "p3cmp8c"):
    if E(f"{tag}_time_s10_v2file.json") and E(f"{tag}_time_s10_origfile.json"):
        for h in ("cc", "mini"): sessions[h].append((tag, pump_session([f"{tag}_time_s10_v2file.json", f"{tag}_time_s10_origfile.json"], h + "_")))

TUNED = [f for f in sorted(os.listdir(f"{X}/results")) if f.startswith("p3_tuned_s10_") and f.endswith(".json") and "trial" not in f and E(f)]
TSESS = {}                                                  # one timing session per file, as for the p3cmp8* files of round 6
for name in TUNED: TSESS.setdefault(name[len("p3_tuned_s10_"):-5], []).append(name)
for sid, names in sorted(TSESS.items()):
    for h in ("cc", "mini"): sessions[h].append(("tuned_" + sid, tuned_session(names, h)))
has = lambda s, q, th: f"duck@{th}" in s[q]                # the control's sessions have no 1-thread runs

gen = J("p3cmp_gen.json")
H = out["harness"] = {}
for h, ss in sessions.items():
    runs = [r for r in gen["runs"] if r["harness"] == h]
    jq = [j for r in runs for j in r["jobs"] if j["stage"] == "quick"]; jo = [j for r in runs for j in r["jobs"] if j["stage"] == "optimize"]
    R = H[h] = {"sessions": [s for s, _ in ss], "templates": {},
                "gen": {"quick_runs": len(jq), "quick_validated": sum(j["status"] == "done" for j in jq), "opt_runs": len(jo), "opt_validated": sum(j["status"] == "done" for j in jo),
                        "quick_s": [min(j["seconds"] for j in jq), med([j["seconds"] for j in jq]), max(j["seconds"] for j in jq)],
                        "quick_usd": [min(j["cost_usd"] for j in jq), med([j["cost_usd"] for j in jq]), max(j["cost_usd"] for j in jq)],
                        "opt_s": [min(j["seconds"] for j in jo), max(j["seconds"] for j in jo)], "opt_usd": [min(j["cost_usd"] for j in jo), max(j["cost_usd"] for j in jo)],
                        "total_usd": round(sum(j["cost_usd"] for j in jq + jo), 2)}}
    per_session_geo = {f"{k}@{th}": [] for k in ("first", "opt") for th in (32, 1)}
    for _, s in ss:
        for th in (32, 1):
            if not has(s, "u1", th): continue
            per_session_geo[f"first@{th}"].append(gm([s[q][f"duck@{th}"] / med(s[q][f"first@{th}"]) for q in Q5]))
            per_session_geo[f"opt@{th}"].append(gm([s[q][f"duck@{th}"] / s[q][f"opt@{th}"] for q in Q5]))
    R["geo"] = {k: {"median": med(v), "min": min(v), "max": max(v), "sessions": v} for k, v in per_session_geo.items()}
    for q in Q5:
        rq = [r for r in runs if r["template"] == q]
        sq = [j for r in rq for j in r["jobs"] if j["stage"] == "quick"]; so = [j for r in rq for j in r["jobs"] if j["stage"] == "optimize"]
        e = R["templates"][q] = {}
        for th in (32, 1):
            st_ = [s for _, s in ss if has(s, q, th)]
            e[f"duck_ms@{th}"] = med([s[q][f"duck@{th}"] for s in st_]) * 1000
            e[f"first_ms@{th}"] = [med([s[q][f"first@{th}"][i] for s in st_]) * 1000 for i in range(len(st_[0][q][f"first@{th}"]))]
            e[f"opt_ms@{th}"] = med([s[q][f"opt@{th}"] for s in st_]) * 1000
            e[f"first_x@{th}"] = sorted(e[f"duck_ms@{th}"] / x for x in e[f"first_ms@{th}"]); e[f"opt_x@{th}"] = e[f"duck_ms@{th}"] / e[f"opt_ms@{th}"]
        e["quick_s"] = sorted(j["seconds"] for j in sq); e["quick_usd"] = sorted(j["cost_usd"] for j in sq)
        e["opt_s"] = so[0]["seconds"]; e["opt_usd"] = so[0]["cost_usd"]
        d, a_q, a_o = e["duck_ms@32"] / 1000, med(e["first_ms@32"]) / 1000, e["opt_ms@32"] / 1000
        tq, cq = med(e["quick_s"]), med(e["quick_usd"])
        e["be_time_quick"] = tq / (d - a_q) if d > a_q else None; e["be_usd_quick"] = cq / ((d - a_q) * PRICE) if d > a_q else None
        e["be_time_total"] = (tq + e["opt_s"]) / (d - a_o) if d > a_o else None; e["be_usd_total"] = (cq + e["opt_usd"]) / ((d - a_o) * PRICE) if d > a_o else None
for R in H.values():                          # the round-5 key names, so that make_fig1.py and demo/agentdb/boundary.py read either file
    for e in R["templates"].values():
        for th in (32, 1): e[f"quick_ms@{th}"] = e[f"first_ms@{th}"]; e[f"quick_x@{th}"] = e[f"first_x@{th}"]
# ---- the tuned-DuckDB control: per template the better of the plain schema and the denormalized table -------------------------
TN = out["pumps_tuned"] = {"sessions": [n for n, s in sessions["cc"] if "wide@32" in s["u1"]], "note": "bench/p3_tuned.py; best = min(plain, wide) per template"}
for h in ("cc", "mini"):
    ws = [s for _, s in sessions[h] if "wide@32" in s["u1"]]
    if not ws: continue
    best = lambda s, q: min(s[q]["duck@32"], s[q]["wide@32"])
    g = {"wide_over_plain": [gm([s[q]["duck@32"] / s[q]["wide@32"] for q in Q5]) for s in ws],
         "best_over_plain": [gm([s[q]["duck@32"] / best(s, q) for q in Q5]) for s in ws],
         "first_over_plain": [gm([s[q]["duck@32"] / med(s[q]["first@32"]) for q in Q5]) for s in ws],
         "opt_over_plain": [gm([s[q]["duck@32"] / s[q]["opt@32"] for q in Q5]) for s in ws],
         "first_over_wide": [gm([s[q]["wide@32"] / med(s[q]["first@32"]) for q in Q5]) for s in ws],
         "opt_over_wide": [gm([s[q]["wide@32"] / s[q]["opt@32"] for q in Q5]) for s in ws],
         "first_over_best": [gm([best(s, q) / med(s[q]["first@32"]) for q in Q5]) for s in ws],
         "opt_over_best": [gm([best(s, q) / s[q]["opt@32"] for q in Q5]) for s in ws]}
    TN[h] = {k: {"median": med(v), "min": min(v), "max": max(v), "sessions": v} for k, v in g.items()}
    TN[h]["templates"] = {}
    for q in Q5:
        e = {"plain_ms": med([s[q]["duck@32"] for s in ws]) * 1000, "wide_ms": med([s[q]["wide@32"] for s in ws]) * 1000, "best_ms": med([best(s, q) for s in ws]) * 1000,
             "first_ms": [med([s[q]["first@32"][i] for s in ws]) * 1000 for i in range(len(ws[0][q]["first@32"]))], "opt_ms": med([s[q]["opt@32"] for s in ws]) * 1000}
        t_ = H[h]["templates"][q]; d, a_q, a_o = e["best_ms"] / 1000, med(e["first_ms"]) / 1000, e["opt_ms"] / 1000
        e["first_x_best"] = d / a_q; e["opt_x_best"] = d / a_o
        dp = e["plain_ms"] / 1000                           # the same sessions against DuckDB on the schema
        e["first_x_plain"] = dp / a_q
        e["be_usd_first_plain"] = med(t_["quick_usd"]) / ((dp - a_q) * PRICE) if dp > a_q * 1.15 else None
        e["be_time_first_plain"] = med(t_["quick_s"]) / (dp - a_q) if dp > a_q * 1.15 else None
        e["be_usd_optstage_plain"] = t_["opt_usd"] / ((a_q - a_o) * PRICE) if a_q > a_o else None
        e["be_usd_first"] = med(t_["quick_usd"]) / ((d - a_q) * PRICE) if d > a_q * 1.15 else None       # within 15%: no clear break-even, as above
        e["be_usd_total"] = (med(t_["quick_usd"]) + t_["opt_usd"]) / ((d - a_o) * PRICE) if d > a_o * 1.15 else None
        TN[h]["templates"][q] = e

# ---- the validation gate (development store) against the full-size store: the 15 first programs of Claude Code ------------------
import glob
def gate_speed(meta):
    runs = [r for r in (meta.get("report") or {}).get("runs", []) if r["verdict"] == "EXACT" and r.get("threads") == 32 and r.get("seconds") and r.get("reference_seconds")]
    return gm([r["reference_seconds"] / r["seconds"] for r in runs]) if runs else None
G = out["gate"] = {"note": "gate = geometric mean of reference/program time over the validation runs at 32 threads on the development store (6M readings); "
                           "full = the program's median over the timing sessions against DuckDB's on the 60M store", "programs": []}
def session_ratios(run, q):
    """DuckDB's time / the first program's time on the full-size store, one value per timing session that has both."""
    out_ = []
    def geo(d, k):
        v = [x["t"][k] for x in d["templates"][q]["sets"] if x.get("t") and not x["default"] and k in x["t"]]
        return gm(v) if v else None
    pairs = [(["p3_time_s10_v2file.json", "p3_time_s10_origfile.json"], run[3:] if run.startswith("cc_") else run)]      # session r5 names its runs r1_u1
    pairs += [([f"{tag}_time_s10_v2file.json", f"{tag}_time_s10_origfile.json"], run) for tag in ("p3cmp8", "p3cmp8b", "p3cmp8c")]
    for files, name in pairs:
        if not all(E(x) for x in files): continue
        tf = [J(x) for x in files]; key = f"{name}/quick@32"
        if all(geo(d, key) for d in tf): out_.append(min(geo(d, "duck@32") for d in tf) / gm([geo(d, key) for d in tf]))
    for sid, names in sorted(TSESS.items()):
        rs_ = []
        for name in names:
            d = J(name); S_ = [x for x in d["templates"][q]["sets"] if not x["default"]]
            rs_.append(d["templates"][q]["duck_ms"] / 1000 / gm([x["t"][f"{run}/quick"] for x in S_]))
        out_.append(med(rs_))
    return out_


for run in [r for r in gen["runs"] if r["harness"] == "cc"]:
    m = glob.glob(os.path.join(run["var"], "cache", "*", "quick", "meta.json"))
    if not m: continue
    ratios = session_ratios(run["run"], run["template"]); gs = gate_speed(json.load(open(m[0])))
    G["programs"].append({"run": run["run"], "template": run["template"], "gate_speedup": gs, "full_speedup": med(ratios) if ratios else None, "full_sessions": len(ratios),
                          "gate_admits": gs is None or gs > 1, "faster_at_full_size": bool(ratios) and med(ratios) > 1})
G["admitted"] = sum(p["gate_admits"] for p in G["programs"]); G["faster_full"] = sum(p["faster_at_full_size"] for p in G["programs"])
G["gate_wrong"] = sum(p["gate_admits"] != p["faster_at_full_size"] for p in G["programs"])
G["admitted_but_slower"] = sorted(p["run"] for p in G["programs"] if p["gate_admits"] and not p["faster_at_full_size"])
G["held_but_faster"] = sorted(p["run"] for p in G["programs"] if not p["gate_admits"] and p["faster_at_full_size"])

if os.path.exists(f"{X}/results/redset.json"): out["redset_file"] = "redset.json"
out["pumps"] = H["cc"]["templates"]; out["pumps_gen"] = H["cc"]["gen"]
out["pumps_geo"] = {f"{k}@{th}": H["cc"]["geo"][f"{g}@{th}"]["median"] for k, g in (("quick", "first"), ("opt", "opt")) for th in (32, 1)}
out["pumps_geo"]["sessions"] = H["cc"]["geo"]
out["pumps_correct"] = r5["pumps_correct"]
if os.path.exists(f"{X}/results/p3o_correct.json"):
    c = J("p3o_correct.json"); rr = [x for x in c["runs"] if "run" in x]
    out["mini_correct"] = {"runs": len(rr), "exact": sum(x["verdict"] == "EXACT" for x in rr), "stores": len(c["counts"]), "programs": c["programs"]}

# ---- TPC-H ---------------------------------------------------------------------------------------------------------------
def tpch_session(a, b):
    A, B = J(a)["runs"], J(b)["runs"]; res = {}
    for q in QT:
        g = lambda runs, k: gm([x["t"][k] for x in runs[q][1:]])
        res[q] = {"duck": min(g(A, "duck_native"), g(B, "duck_native")), "agent": gm([g(A, "agent_param"), g(B, "agent_param")]),
                  "m2": gm([g(A, "agent_m2"), g(B, "agent_m2")])}
    return res
ts = [("r5", tpch_session("p1c_sf10_t32.json", "p1d_sf10_t32.json"))]
for s in ("e", "g"):
    if E(f"p1{s}_sf10_t32.json") and E(f"p1{s}v2_sf10_t32.json"): ts.append((s, tpch_session(f"p1{s}_sf10_t32.json", f"p1{s}v2_sf10_t32.json")))
T = {}
for q in QT:
    e = T[q] = dict(r5["tpch"][q])                                        # 1-thread, wide and Hyper numbers stay as measured in round 5
    e["duck_ms@32"] = med([s[q]["duck"] for _, s in ts]) * 1000; e["agent_ms@32"] = med([s[q]["agent"] for _, s in ts]) * 1000
    e["m2_ms@32"] = med([s[q]["m2"] for _, s in ts]) * 1000
    e["x@32"] = e["duck_ms@32"] / e["agent_ms@32"]; e["m2_x@32"] = e["duck_ms@32"] / e["m2_ms@32"]
    e["x@32_sessions"] = [s[q]["duck"] / s[q]["agent"] for _, s in ts]
geo = lambda key, s: gm([s[q]["duck"] / s[q][key] for q in QT])
tg = dict(r5["tpch_geo"])
xs = [geo("agent", s) for _, s in ts]; ms = [geo("m2", s) for _, s in ts]
tg.update({"x@32": med(xs), "x@32_min": min(xs), "x@32_max": max(xs), "x@32_sessions": xs, "m2_x@32": med(ms), "m2_x@32_sessions": ms,
           "range@32": [min(T[q]["x@32"] for q in QT), max(T[q]["x@32"] for q in QT)], "sessions": [n for n, _ in ts]})
out["tpch"] = T; out["tpch_geo"] = tg
for k in ("hits", "hits_geo", "q12"): out[k] = r5[k]
json.dump(out, open(f"{X}/results/summary_r6.json", "w"), indent=1)

# ---- numbers for the paper -----------------------------------------------------------------------------------------------
P, PG, PGen = out["pumps"], H["cc"]["geo"], out["pumps_gen"]; M = H["mini"]
f1 = lambda x: f"{x:.1f}"; f2 = lambda x: f"{x:.2f}"
def big(x):
    if x is None: return "never"
    return f"{x / 1e6:.1f}~million" if x >= 1e6 else f"{round(x, -2 if x < 1e5 else -3):,.0f}".replace(",", "{,}")
# break-even range over the templates whose first programs are clearly faster (median speed-up >= 1.15, the "about equal"
# band of the demo); a template whose programs are within 15% of DuckDB has a break-even that swings between millions of
# runs and never from one timing session to the next, so it is named instead (the paper: "U2's barely")
clear = [q for q in Q5 if st.median(P[q]["first_x@32"]) >= 1.15 and P[q]["be_time_quick"]]
be_t = [P[q]["be_time_quick"] for q in clear]; be_u = [P[q]["be_usd_quick"] for q in clear]
never = [q.upper() for q in Q5 if q not in clear]
mini_earlier = sum(1 for q in Q5 if M["templates"][q]["be_time_quick"] and P[q]["be_time_quick"] and M["templates"][q]["be_time_quick"] < P[q]["be_time_quick"]
                   or (M["templates"][q]["be_time_quick"] and not P[q]["be_time_quick"]))
mini_never = [q.upper() for q in Q5 if M["templates"][q]["be_time_quick"] is None]
opt_be = [P[q]["opt_usd"] / ((st.median(P[q]["first_ms@32"]) - P[q]["opt_ms@32"]) / 1000 * PRICE) for q in Q5 if st.median(P[q]["first_ms@32"]) > P[q]["opt_ms@32"]]
nums = {
    "PumpFirst": f1(PG["first@32"]["median"]), "PumpFirstLo": f1(PG["first@32"]["min"]), "PumpFirstHi": f1(PG["first@32"]["max"]),
    "PumpOpt": f1(PG["opt@32"]["median"]), "PumpOptLo": f1(PG["opt@32"]["min"]), "PumpOptHi": f1(PG["opt@32"]["max"]),
    "PumpOptOne": f1(PG["opt@1"]["median"]), "PumpSessions": str(len(H["cc"]["sessions"])),
    "PumpGenSLo": f"{PGen['quick_s'][0]:.0f}", "PumpGenSHi": f"{PGen['quick_s'][2]:.0f}", "PumpGenUsdLo": f2(PGen["quick_usd"][0]), "PumpGenUsdHi": f2(PGen["quick_usd"][2]),
    "PumpOptSLo": f"{PGen['opt_s'][0]:.0f}", "PumpOptSHi": f"{PGen['opt_s'][1]:.0f}", "PumpOptUsdLo": f2(PGen["opt_usd"][0]), "PumpOptUsdHi": f2(PGen["opt_usd"][1]),
    "PumpBeTimeLo": big(min(be_t)), "PumpBeTimeHi": big(max(be_t)), "PumpBeUsdLo": big(min(be_u)), "PumpBeUsdHi": big(max(be_u)),
    "PumpNever": ", ".join(never) or "none", "PumpClearN": str(len(clear)),
    "TpchX": f1(tg["x@32"]), "TpchXLo": f1(tg["x@32_min"]), "TpchXHi": f1(tg["x@32_max"]), "TpchSessions": str(len(ts)),
    "TpchQLo": f1(tg["range@32"][0]), "TpchQHi": f"{tg['range@32'][1]:.0f}", "TpchOne": f"{tg['x@1']:.0f}", "TpchMtwo": f1(tg["m2_x@32"]),
    "TpchWide": f1(tg["x_best_duck@32"]), "TpchHyper": f1(tg["x_hyper"]), "HitsX": f1(out["hits_geo"]["x@32"]),
    "MiniFirst": f2(M["geo"]["first@32"]["median"]), "CcFirst": f2(H["cc"]["geo"]["first@32"]["median"]),
    "MiniOpt": f2(M["geo"]["opt@32"]["median"]), "CcOpt": f2(H["cc"]["geo"]["opt@32"]["median"]),
    "MiniGenUsdLo": f2(M["gen"]["quick_usd"][0]), "MiniGenUsdHi": f2(M["gen"]["quick_usd"][2]), "MiniGenSLo": f"{M['gen']['quick_s'][0]:.0f}", "MiniGenSHi": f"{M['gen']['quick_s'][2]:.0f}",
    "MiniGenSMed": f"{M['gen']['quick_s'][1]:.0f}", "CcGenSMed": f"{PGen['quick_s'][1]:.0f}", "MiniGenUsdMed": f2(M["gen"]["quick_usd"][1]), "CcGenUsdMed": f2(PGen["quick_usd"][1]),
    "MiniTotalUsd": f2(M["gen"]["total_usd"]), "MiniEarlier": str(mini_earlier), "MiniNever": ", ".join(mini_never) or "none",
    "MiniRuns": f"{out.get('mini_correct', {}).get('runs', 0):,}".replace(",", "{,}"),
    # the optimizing stage on its own: its extra dollars against the time it saves over the median first program
    "OptBeUsdLo": big(min(opt_be)), "OptBeUsdHi": big(max(opt_be)),
    "GateAdmit": str(G["admitted"]), "GateFull": str(G["faster_full"]), "GateWrong": str(G["gate_wrong"]),
}
import time as _time
def _days(files): return len({_time.strftime("%F", _time.gmtime(os.path.getmtime(f"{X}/results/{x}"))) for x in files if os.path.exists(f"{X}/results/{x}")})
_pump_files = ["p3_time_s10_v2file.json"] + [f"{tag}_time_s10_v2file.json" for tag in ("p3cmp8", "p3cmp8b", "p3cmp8c")] + TUNED
_words = {1: "one", 2: "two", 3: "three", 4: "four", 5: "five", 6: "six", 7: "seven"}
nums["PumpDays"] = _words.get(_days(_pump_files), str(_days(_pump_files)))
nums["TpchDays"] = _words.get(_days(["p1c_sf10_t32.json", "p1e_sf10_t32.json", "p1g_sf10_t32.json"]), "two")
nums["MiniSessions"] = str(len(H["mini"]["sessions"]))
TC = TN.get("cc")
if TC:
    bt = [e["be_usd_total"] for e in TC["templates"].values() if e["be_usd_total"]]
    # Table I and every break-even of the paper come from these sessions: the only ones that time all columns together
    cq = [q for q in Q5 if TC["templates"][q]["be_usd_first_plain"]]
    bu = [TC["templates"][q]["be_usd_first_plain"] for q in cq]; btm = [TC["templates"][q]["be_time_first_plain"] for q in cq]
    bo = [TC["templates"][q]["be_usd_optstage_plain"] for q in Q5 if TC["templates"][q]["be_usd_optstage_plain"]]
    nums.update({"PumpBeUsdLo": big(min(bu)), "PumpBeUsdHi": big(max(bu)), "PumpBeTimeLo": big(min(btm)), "PumpBeTimeHi": big(max(btm)),
                 "PumpClearN": str(len(cq)), "PumpNever": ", ".join(q.upper() for q in Q5 if q not in cq) or "none",
                 "OptBeUsdLo": big(min(bo)), "OptBeUsdHi": big(max(bo))})
    nums.update({"TunedSessions": str(len(TN["sessions"])), "TunedWide": f2(TC["best_over_plain"]["median"]),
                 "TunedFirst": f2(TC["first_over_best"]["median"]), "TunedFirstLo": f2(TC["first_over_best"]["min"]), "TunedFirstHi": f2(TC["first_over_best"]["max"]),
                 "TunedOpt": f1(TC["opt_over_best"]["median"]), "TunedOptLo": f1(TC["opt_over_best"]["min"]), "TunedOptHi": f1(TC["opt_over_best"]["max"]),
                 "TunedFirstClear": str(sum(1 for e in TC["templates"].values() if e["be_usd_first"])), "TunedOptClear": str(len(bt)),
                 "TunedOptBeLo": big(min(bt)) if bt else "never", "TunedOptBeHi": big(max(bt)) if bt else "never",
                 "TunedMiniFirst": f2(TN["mini"]["first_over_best"]["median"]), "TunedMiniOpt": f1(TN["mini"]["opt_over_best"]["median"])})
if os.path.exists(f"{X}/results/redset.json"):
    rs = J("redset.json"); pct = lambda v: (f"{v * 100:.0f}" if v >= 0.095 else f"{v * 100:.1f}" if v >= 0.00095 else f"{v * 100:.2f}")
    words = {"provisioned": "Prov", "serverless": "Serv"}
    for name, w in words.items():
        d = rs["sets"].get(name)
        if not d: continue
        s = d["settings"]["first"]; p = s["pooled"]; r = p["ski"][str(s["rule_theta"])]; pi = s["per_instance"]
        if d["settings"].get("open"):               # 2026-12-04: the same share under the open harness's cheaper, slower programs
            nums[f"Rs{w}OpenPay"] = pct(d["settings"]["open"]["pooled"]["share_templates_paying"])
        nums.update({f"Rs{w}Templates": f"{p['templates'] / 1e6:.1f}~million" if p["templates"] >= 1e6 else f"{round(p['templates'], -3):,}".replace(",", "{,}"),
                     f"Rs{w}Selects": f"{d['scope']['selects'] / 1e6:.0f}~million" if d["scope"]["selects"] >= 1e7 else f"{d['scope']['selects'] / 1e6:.1f}~million",
                     f"Rs{w}Instances": str(pi["instances"]), f"Rs{w}Once": pct(p["share_templates_once"]),
                     f"Rs{w}Pay": pct(p["share_templates_paying"]), f"Rs{w}PayTime": pct(p["share_time_in_paying"]), f"Rs{w}PayInst": str(pi["instances_with_a_paying_template"]),
                     f"Rs{w}Always": f"{p['always_over_never']:.0f}", f"Rs{w}Rule": pct(1 - r["over_never"]), f"Rs{w}Oracle": pct(1 - p["oracle_over_never"]),
                     f"Rs{w}RuleOverOracle": pct(r["over_oracle"] - 1), f"Rs{w}RuleGens": f"{r['generations']:,}".replace(",", "{,}")})
    nums["RsThresholdHours"] = f1(rs["sets"]["provisioned"]["settings"]["first"]["threshold_hours"]) if "provisioned" in rs["sets"] else "1.0"
    nums["RsInstances"] = str(sum(d["settings"]["first"]["per_instance"]["instances"] for d in rs["sets"].values()))
    nums["RsTemplates"] = f"{sum(d['settings']['first']['pooled']['templates'] for d in rs['sets'].values()) / 1e6:.1f}~million"
# costs the runtime itself adds, and the transaction engine's own break-even
s_first = PG["first@32"]["median"]
nums["DualShare"] = f"{(1 / 20) / (1 - 1 / s_first) * 100:.0f}"          # share of a first program's saving that one comparison in 20 costs
nums["SessionMachineUsd"] = f2(PGen["quick_s"][1] * PRICE)               # machine time of a median first stage, if it were charged in full
e3 = J("e3.json")["timing"]; fs = J("e3_fsync_nvme.json")["runs"]
sq = max(v["commits_per_s"] for k, v in fs.items() if k.startswith("sqlite"))
nums["TxnBeSync"] = f"{9 / ((1 / sq - 1 / fs['agent']['commits_per_s']) * PRICE) / 1e6:.0f}~million"
nums["TxnBeNoSync"] = f"{9 / ((med(e3['sqlite_off_run']['s']) - med(e3['agent_run']['s'])) / 1e6 * PRICE) / 1e9:.1f}~billion"
nums["PumpRunsBoth"] = f"{out['pumps_correct'].get('runs', 5808) + out.get('mini_correct', {}).get('runs', 0):,}".replace(",", "{,}")
if os.path.exists(f"{X}/results/redset.json"):
    for name, w in (("provisioned", "Prov"), ("serverless", "Serv")):
        for key, tag in (("first_tuned", "TunedRule"), ("optimized_tuned", "OptTunedRule")):
            s_ = rs["sets"].get(name, {}).get("settings", {}).get(key)
            if s_: nums[f"Rs{w}{tag}"] = pct(max(0.0, 1 - s_["pooled"]["ski"][str(s_["rule_theta"])]["over_never"]))
        if rs["sets"].get(name, {}).get("settings", {}).get("optimized_tuned"):
            nums[f"Rs{w}OptTunedOracle"] = pct(1 - rs["sets"][name]["settings"]["optimized_tuned"]["pooled"]["oracle_over_never"])
# the running example: Q3, compiled live through the runtime on 2026-11-29 (bench/q3_time.py, results/q3_live_gen.json)
APPLY_TMPFS = J("maint_sf10.json")["sf10 0.1% tmpfs"]["median_s"]   # seconds to apply a 0.1% batch to the SF10 store (maint/)
APPLY_SYNC = 20.5                                                   # the same on the rotating disk with a sync (README, table of round 4)
q3s = sorted(f for f in os.listdir(f"{X}/results") if f.startswith("q3_time_s") and f.endswith(".json"))
if q3s and os.path.exists(f"{X}/results/q3_live_gen.json"):
    QS, qg = [J(f) for f in q3s], J("q3_live_gen.json")              # every run of q3_time.py is one timing session
    jq, jo = (next(j for j in qg["jobs"] if j["stage"] == s) for s in ("quick", "optimize"))
    m3 = lambda k: med([q["geo_ms"][k] for q in QS]) / 1000
    d_, p_, o_ = m3("duck"), m3("quick"), m3("optimized")
    out["q3"] = {"sessions": len(QS), "duck_ms": d_ * 1000, "quick_ms": p_ * 1000, "opt_ms": o_ * 1000,
                 "range_ms": {k: [min(q["geo_ms"][k] for q in QS), max(q["geo_ms"][k] for q in QS)] for k in ("duck", "quick", "optimized")},
                 "quick_s": jq["seconds"], "agent_s": jq.get("agent_seconds"), "quick_usd": jq["cost_usd"], "opt_s": jo["seconds"], "opt_usd": jo["cost_usd"],
                 "be_usd_quick": jq["cost_usd"] / ((d_ - p_) * PRICE), "be_time_quick": jq["seconds"] / (d_ - p_),
                 "be_usd_both": (jq["cost_usd"] + jo["cost_usd"]) / ((d_ - o_) * PRICE),
                 "batch_runs": APPLY_TMPFS / (d_ - p_), "batch_runs_sync": APPLY_SYNC / (d_ - p_), "all_exact": all(q["all_exact"] for q in QS),
                 "jobs": [{k: j.get(k) for k in ("stage", "status", "seconds", "agent_seconds", "cost_usd", "turns", "validated")} for j in qg["jobs"]]}
    q3 = out["q3"]
    nums.update({"QtDuckMs": f"{q3['duck_ms']:.0f}", "QtProgMs": f1(q3["quick_ms"]), "QtGenMin": f"{(q3['agent_s'] or q3['quick_s']) / 60:.0f}",
                 "QtGenUsd": f2(q3["quick_usd"]), "QtGenS": f"{q3['quick_s']:.0f}", "QtBeUsd": big(q3["be_usd_quick"]), "QtSessions": str(q3["sessions"]),
                 "QtOptMs": f1(q3["opt_ms"]), "QtX": f"{q3['duck_ms'] / q3['quick_ms']:.0f}",
                 "QtBatchRuns": f"{q3['batch_runs']:.0f}", "QtBatchRunsSync": f"{q3['batch_runs_sync']:.0f}"})
# 2026-12-01: numbers the rewritten text leads with
_tt = TN["cc"]["templates"]
_xs = [_tt[q]["plain_ms"] / _tt[q]["opt_ms"] for q in Q5]
nums["PumpOptMaxX"] = f1(max(_xs)); nums["PumpOptTableGeo"] = f1(gm(_xs))
nums["PumpOptMinX"] = f1(min(_xs))                # 2026-12-04: the text gives the per-template range once Table I is gone
if "q3" in out:                                    # 2026-12-04: Q3 stage by stage, for the long version of the paper
    _q = out["q3"]
    nums.update({"QtOptS": f"{_q['opt_s']:.0f}", "QtOptUsd": f2(_q["opt_usd"]), "QtOptX": f"{_q['duck_ms'] / _q['opt_ms']:.0f}",
                 "QtBeBoth": big(_q["be_usd_both"]),
                 # executions of the first program after which the optimizing stage alone has repaid its dollars
                 "QtOptBe": big(_q["opt_usd"] / ((_q["quick_ms"] - _q["opt_ms"]) / 1000 * PRICE))})
    # 2026-12-04: the same template under the rule itself. The rule waits until the engine has
    # spent c/(1 - 1/s) dollars (medians of the recorded generations), then pays for the first stage; from first sight
    # the template is in the black once the saving since the handover has repaid that stage.
    _thr_s = PGen["quick_usd"][1] / (1 - 1 / s_first) / PRICE
    _wait = _thr_s / (_q["duck_ms"] / 1000)
    nums.update({"QtRuleUsd": f2(PGen["quick_usd"][1] / (1 - 1 / s_first)), "QtRuleRuns": big(_wait),
                 "QtRuleBe": big(_wait + _q["be_usd_quick"]),
                 "QtRuleBeBoth": big(_wait + _q["be_usd_both"])})
_runs_broken = 1004 + int(nums["PumpRunsBoth"].replace("{,}", "")) + 840          # TPC-H programs, pump programs, facts removed (840 runs)
nums["CorrectRuns"] = f"{_runs_broken:,}".replace(",", "{,}")
nums["QtBeHours"] = f"{out['q3']['be_usd_quick'] / 3600:.0f}" if "q3" in out else "?"
json.dump(out, open(f"{X}/results/summary_r6.json", "w"), indent=1)
TEX = f"{ROOT}/paper/overleaf" if os.path.isdir(f"{ROOT}/paper/overleaf") else f"{X}/results"      # code-only checkout: next to the results
with open(f"{TEX}/numbers.tex", "w") as f:
    f.write("% generated by ProbeExp/bench/summary_r6.py from results/summary_r6.json; do not edit by hand\n")
    for k, v in nums.items(): f.write(f"\\newcommand{{\\{k}}}{{{v}}}\n")
print(json.dumps(nums, indent=0))

# ---- Table I of the paper: the unseen workload, Claude Code programs, median session ----------------------------------------
rng = lambda xs, fmt: fmt(min(xs)) if fmt(min(xs)) == fmt(max(xs)) else f"{fmt(min(xs))}--{fmt(max(xs))}"
ms = lambda x: f"{x:.1f}"
with open(f"{TEX}/table_pumps.tex", "w") as f:
    f.write("% generated by ProbeExp/bench/summary_r6.py; median timing session, 32 threads\n")
    W_ = TN["cc"]["templates"]                    # the control's sessions: every column timed together
    kx = lambda x: "--" if x is None else f"{x / 1000:,.0f}".replace(",", "{,}")
    # 2026-12-01: one baseline per break-even column confused readers (first program against DuckDB on the schema, both
    # stages against the better DuckDB). The table now gives the optimized program's speed-up over DuckDB on the schema and the
    # first program's break-even against the same DuckDB; the break-even against the denormalized table is in the text.
    f.write("  \\begin{tabular}{@{}lrrrrrr@{}}\n    \\toprule\n     & \\multicolumn{2}{c}{DuckDB, ms} & \\multicolumn{2}{c}{Programs, ms} & Speed-up & $N^*_\\$$ \\\\\n"
            "     & schema & denorm. & first & optimized & optimized & first \\\\\n    \\midrule\n")
    for q in Q5:
        e = W_[q]
        f.write(f"    {q.upper()} & {ms(e['plain_ms'])} & {ms(e['wide_ms'])} & {rng(e['first_ms'], ms)} & \\textbf{{{ms(e['opt_ms'])}}} & "
                f"\\textbf{{{e['plain_ms'] / e['opt_ms']:.1f}$\\times$}} & {kx(e['be_usd_first_plain'])}{'' if e['be_usd_first_plain'] is None else 'k'} \\\\\n")
    f.write("    \\bottomrule\n  \\end{tabular}\n")
print("wrote numbers.tex and table_pumps.tex")
