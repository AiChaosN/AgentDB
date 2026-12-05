#!/usr/bin/env python3
"""Time the live-compiled Q3 programs (quick and optimized tier, session of 2026-11-29, demo/recorded/q3) against
DuckDB on TPC-H SF10: the running example of the paper and the query the demo's tour follows.
   .venv/bin/python bench/q3_time.py --out results/q3_time.json
DuckDB: in process, prepared statement, both database files (as loaded by 1.5.3 and as rewritten by 2.0.1; the faster
one is the reference, as everywhere). Programs: whole processes. Default parameters and 8 sets from TPC-H's
substitution domain for Q3 (segment; one date in March 1995 for both date parameters), 32 threads, median of --reps."""
import argparse, json, math, os, random, statistics as st, subprocess, sys, time
import duckdb

X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")); ROOT = os.path.dirname(X)
sys.path.insert(0, f"{ROOT}/demo")
from agentdb.executor import fmt                                    # noqa: E402
from agentdb.validator import compare                               # noqa: E402

ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--reps", type=int, default=7)
ap.add_argument("--recorded", default=f"{ROOT}/demo/recorded/q3"); a = ap.parse_args()
S = json.load(open(f"{a.recorded}/session.json")); sql = S["sql"].strip().rstrip(";")
dbs = {"orig": f"{ROOT}/pilot/data/sf10/tpch.duckdb", "v2": f"{ROOT}/pilot/data/sf10/tpch.v2.duckdb"}
dbs = {k: f for k, f in dbs.items() if os.path.exists(f)}
store = f"{X}/stores/agent_sf10"
progs = {k: f"{a.recorded}/{d}/query" for k, d in (("quick", "quick"), ("optimized", "optimize")) if os.path.exists(f"{a.recorded}/{d}/query")}
rnd = random.Random(3); segs = ["AUTOMOBILE", "BUILDING", "FURNITURE", "MACHINERY", "HOUSEHOLD"]
sets = [[p["default"] for p in S["params"]]]
for _ in range(8):
    d = f"1995-03-{rnd.randint(1, 31):02d}"; sets.append([rnd.choice(segs), d, d])
for f in list(dbs.values()) + [os.path.join(dp, x) for dp, _, fs in os.walk(store) for x in fs]: subprocess.run(["cat", f], stdout=subprocess.DEVNULL)
cons = {}
for k, f in dbs.items():
    cons[k] = duckdb.connect(f, read_only=True); cons[k].execute("SET threads=32"); cons[k].execute(f"PREPARE q AS {sql}")
lit = lambda v: "'" + str(v).replace("'", "''") + "'"
res = {"duckdb": duckdb.__version__, "files": dbs, "recorded": a.recorded, "threads": 32, "reps": a.reps, "started": time.strftime("%F %T"),
       "loadavg": os.getloadavg(), "sets": []}
for ps in sets:
    call = f"EXECUTE q({', '.join(lit(v) for v in ps)})"
    cur = cons[next(iter(cons))].execute(call); exp = [[fmt(v) for v in r] for r in cur.fetchall()]; types = [str(d[1]) for d in cur.description]
    e = {"params": ps, "rows": len(exp)}
    for k, con in cons.items():
        con.execute(call).fetchall(); ts = []
        for _ in range(a.reps): t0 = time.perf_counter(); con.execute(call).fetchall(); ts.append(time.perf_counter() - t0)
        e["duck_" + k] = st.median(ts)
    for k, b in progs.items():
        subprocess.run([b, store, "32", *ps], capture_output=True); ts = []
        for _ in range(a.reps):
            t0 = time.perf_counter(); p = subprocess.run([b, store, "32", *ps], capture_output=True); ts.append(time.perf_counter() - t0)
        rows = [ln.split("|") for ln in p.stdout.decode().split("\n") if ln]
        e[k] = st.median(ts); e[k + "_ok"] = p.returncode == 0 and compare(types, exp, rows)[0] in ("EXACT", "APPROX")
    res["sets"].append(e)
gm = lambda xs: math.exp(sum(map(math.log, xs)) / len(xs))
R = res["sets"][1:]                                               # the default set is left out, as in the other sessions
res["geo_ms"] = {"duck": round(min(gm([e["duck_" + k] for e in R]) for k in cons) * 1000, 3), **{k: round(gm([e[k] for e in R]) * 1000, 3) for k in progs}}
res["all_exact"] = all(e[k + "_ok"] for e in res["sets"] for k in progs)
print(res["geo_ms"], "all exact:", res["all_exact"])
json.dump(res, open(a.out, "w"), indent=1)
