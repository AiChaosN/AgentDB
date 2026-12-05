#!/usr/bin/env python3
"""Time the live-compiled Q12 programs (quick and optimized tier, session of 2026-11-21) against DuckDB on TPC-H SF10.
   q12_time.py --out results/q12_time.json     (DUCK_FILE_SUFFIX=.v2 uses the database file rewritten by this DuckDB)"""
import argparse, json, math, os, random, statistics as st, subprocess, time
import duckdb
X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")); ROOT = os.path.dirname(X)
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--reps", type=int, default=7); a = ap.parse_args()
db = f"{ROOT}/pilot/data/sf10/tpch.duckdb"; v = os.environ.get("DUCK_FILE_SUFFIX")
if v and os.path.exists(db[:-7] + v + ".duckdb"): db = db[:-7] + v + ".duckdb"
store = f"{X}/stores/agent_sf10"; T = json.load(open(f"{ROOT}/demo/var/q12_template.json")); sql = T["sql"]
progs = {"quick": f"{ROOT}/demo/recorded/q12/quick/query", "optimized": f"{ROOT}/demo/recorded/q12/optimize/query"}
rnd = random.Random(12); modes = ["REG AIR", "AIR", "RAIL", "SHIP", "TRUCK", "MAIL", "FOB"]
sets = [[p["default"] for p in T["params"]]] + [[*rnd.sample(modes, 2), f"{y}-01-01", f"{y + 1}-01-01"] for y in (rnd.randint(1993, 1997) for _ in range(8))]
subprocess.run(["cat", db], stdout=subprocess.DEVNULL)
res = {"duckdb": duckdb.__version__, "file": db, "sets": []}
for th in (32, 1):
    con = duckdb.connect(db, read_only=True); con.execute(f"SET threads={th}")
    for ps in sets:
        exp = [[str(x) for x in r] for r in con.execute(sql, ps).fetchall()]; ts = []
        for _ in range(a.reps): t0 = time.perf_counter(); con.execute(sql, ps).fetchall(); ts.append(time.perf_counter() - t0)
        e = {"threads": th, "params": ps, "duck": st.median(ts)}
        for k, b in progs.items():
            subprocess.run([b, store, str(th), *ps], capture_output=True); ts = []
            for _ in range(a.reps):
                t0 = time.perf_counter(); p = subprocess.run([b, store, str(th), *ps], capture_output=True); ts.append(time.perf_counter() - t0)
            e[k] = st.median(ts); e[k + "_ok"] = p.returncode == 0 and [ln.split("|") for ln in p.stdout.decode().split("\n") if ln] == exp
        res["sets"].append(e)
    con.close()
gm = lambda xs: math.exp(sum(map(math.log, xs)) / len(xs))
for th in (32, 1):
    S = [e for e in res["sets"] if e["threads"] == th]
    res[f"geo_ms@{th}"] = {k: round(gm([e[k] for e in S]) * 1000, 2) for k in ("duck", "quick", "optimized")}
    print(th, "threads:", res[f"geo_ms@{th}"], "all exact", all(e["quick_ok"] and e["optimized_ok"] for e in S))
json.dump(res, open(a.out, "w"), indent=1)
