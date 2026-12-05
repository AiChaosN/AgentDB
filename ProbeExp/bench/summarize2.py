#!/usr/bin/env python3
"""Print the round-2 result tables (markdown) from ProbeExp/results/*.json.   summarize2.py [results_dir]"""
import glob, json, math, os, statistics, sys

R = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "results")
gm = lambda xs: math.exp(sum(math.log(x) for x in xs) / len(xs)) if xs else float("nan")
med = statistics.median


def e1():
    for f in sorted(glob.glob(f"{R}/e1_*_t*.json")):
        d = json.load(open(f)); runs = d["runs"]
        print(f"\n### E1 {d['dataset']}, {d['threads']} thr, input {d['input_bytes']/1e9:.2f} GB, load avg {d['loadavg_start'][0]:.1f}")
        print("| system | wall s (median) | in-process s | + fsync of output s | size GB | exits |\n|---|---:|---:|---:|---:|---|")
        for s, r in runs.items():
            ip = [x for x in r["inproc_s"] if x]
            print(f"| {s} | {med(r['wall_s']):.2f} | {med(ip):.2f} | {med(r['flush_s']) if r['flush_s'] else 0:.2f} | "
                  f"{(med(r['bytes'])/1e9 if r['bytes'] else float('nan')):.2f} | {set(r['exit'])} |" if ip else
                  f"| {s} | {med(r['wall_s']):.2f} | — | {med(r['flush_s']) if r['flush_s'] else 0:.2f} | "
                  f"{(med(r['bytes'])/1e9 if r['bytes'] else float('nan')):.2f} | {set(r['exit'])} |")


def e2():
    for f in sorted(glob.glob(f"{R}/e2_*_t*.json")):
        d = json.load(open(f)); runs = d["runs"]
        systems = list(next(iter(runs.values())).keys())
        print(f"\n### E2 {d['dataset']}, {d['threads']} thr, median of {d['reps']} (ms), load avg {d['loadavg_start'][0]:.1f}")
        print("| query | " + " | ".join(systems) + " | agent vs native | agent vs parquet |\n|---|" + "---:|" * (len(systems) + 2))
        sp_n, sp_p = [], []
        for q, rr in runs.items():
            t = {s: med(rr[s]["times"]) * 1000 for s in systems if rr[s]["times"]}
            v = {s: ",".join(sorted(set(rr[s]["verdicts"]))) for s in systems if rr[s]["times"]}
            cells = [f"{t[s]:.1f}" + ("" if v[s] == "EXACT" else f" [{v[s]}]") if s in t else "—" for s in systems]
            a = t.get("agent_store"); n = t.get("duck_native"); p = t.get("duck_parquet_snappy")
            rn = n / a if a and n else None; rp = p / a if a and p else None
            if rn: sp_n.append(rn)
            if rp: sp_p.append(rp)
            print(f"| {q} | " + " | ".join(cells) + f" | {rn and f'{rn:.1f}x' or '—'} | {rp and f'{rp:.1f}x' or '—'} |")
        print(f"| geo-mean | " + " | ".join("" for _ in systems) + f" | {gm(sp_n):.1f}x | {gm(sp_p):.1f}x |")


def e3():
    f = f"{R}/e3.json"
    if not os.path.exists(f): return
    d = json.load(open(f)); T = d["timing"]
    print(f"\n### E3 (load avg {d['loadavg_start'][0]:.1f})")
    for k, c in d.get("correctness", {}).items():
        print(f"- correctness {k}: results_equal={c['results_equal']} dump_equal={c['dump_equal']}")
    print("| measure | median s | runs | all ok |\n|---|---:|---:|---|")
    for k, v in T.items():
        if isinstance(v, dict) and v.get("s"):
            print(f"| {k} | {med(v['s']):.3f} | {len(v['s'])} | {all(v['ok'])} |")
    a = med(T["agent_run"]["s"]); st = med(T["agent_startup"]["s"])
    for k in ("sqlite_off_run", "sqlite_normal_run"):
        s = med(T[k]["s"])
        print(f"- {k}: {1e6/s:,.0f} txn/s; agent {1e6/a:,.0f} txn/s whole process, {1e6/(a-st):,.0f} steady -> {s/a:.1f}x (whole)")
    if "agent_fsync_run" in T:
        n = T["agent_fsync_run"]["lines"]
        print(f"- fsync, {n} lines: agent {n/med(T['agent_fsync_run']['s']):,.0f} txn/s, sqlite {n/med(T['sqlite_fsync_run']['s']):,.0f} txn/s")
    if "duckdb_run" in T:
        n = T["duckdb_run"]["lines"]
        print(f"- duckdb, {n} lines: {n/med(T['duckdb_run']['s']):,.0f} txn/s; load {med(T['duckdb_load']['s']):.2f} s")
    for k in ("agent_db_bytes_after_load", "agent_db_bytes_after_run", "sqlite_db_bytes_after_load"):
        if k in T: print(f"- {k}: {T[k]/1e9:.2f} GB")


e1(); e2(); e3()
