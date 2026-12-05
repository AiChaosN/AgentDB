#!/usr/bin/env python3
"""E2: time the TPC-H queries on DuckDB (native, Parquet) and the E2 agents' programs over the E1 store.
   e2_bench.py --dataset sf10 --threads 32 --reps 5 --out results/e2_sf10_t32.json [--systems ...] [--queries ...]
Every result is checked against the DuckDB-native reference (pilot/bench/oracle.py, check.py).
Stores: ProbeExp/stores/agent_<ds> (built by the E1 loader), ProbeExp/stores/parquet_<comp>_<ds>.
Systems: duck_native, duck_parquet_snappy, duck_parquet_zstd, agent_store, agent_csv (round-1 programs on raw text)."""
import argparse, glob, json, os, statistics, subprocess, sys, time
import duckdb

X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
PILOT = os.path.abspath(os.path.join(X, "..", "pilot"))
sys.path.insert(0, f"{PILOT}/bench")
from oracle import expected, fmt          # noqa: E402
from check import compare                 # noqa: E402

TABLES = ["region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem"]


def files_of(path):
    if os.path.isfile(path): return [path]
    return [f for f in glob.glob(f"{path}/**", recursive=True) if os.path.isfile(f)]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", required=True); ap.add_argument("--threads", type=int, default=32)
    ap.add_argument("--reps", type=int, default=5); ap.add_argument("--out", required=True)
    ap.add_argument("--queries", default="q01,q06,q03,q09,q18")
    ap.add_argument("--systems", default="duck_native,duck_parquet_snappy,agent_store")
    ap.add_argument("--cold", action="store_true", help="correctness only: no pre-warming, no warm-up run")
    a = ap.parse_args()
    ds = a.dataset; systems = a.systems.split(","); queries = a.queries.split(",")
    dsdir = f"{PILOT}/data/{ds}"
    store = f"{X}/stores/agent_{ds}"
    cons, warm = {}, []
    for s in systems:
        if s == "duck_native":
            cons[s] = duckdb.connect(f"{dsdir}/tpch.duckdb", read_only=True); warm.append(os.path.realpath(f"{dsdir}/tpch.duckdb"))
        elif s == "duck_sorted":     # ablation: DuckDB with the E1 agent's row order (bench/build_duck_sorted.py)
            f = f"{X}/stores/duck_sorted_{ds}.duckdb"
            cons[s] = duckdb.connect(f, read_only=True); warm.append(f)
        elif s.startswith("duck_parquet"):
            comp = s.split("_")[2]; pdir = f"{X}/stores/parquet_{comp}_{ds}"
            con = duckdb.connect()
            for t in TABLES:
                con.execute(f"CREATE VIEW {t} AS SELECT * FROM read_parquet('{pdir}/{t}.parquet')")
            cons[s] = con; warm += files_of(pdir)
        elif s in ("agent_store", "agent_fast"):
            warm += files_of(store)
        elif s == "agent_csv":
            warm += [f"{dsdir}/csv/{t}.tbl" for t in TABLES]
    for c in cons.values(): c.execute(f"SET threads={a.threads}")
    if not a.cold:
        keep = set(os.path.realpath(f) for f in warm)
        drop = glob.glob(f"{PILOT}/data/*/*/*") + glob.glob(f"{PILOT}/data/*/tpch.duckdb") + \
            [f for p in glob.glob(f"{X}/stores/*") for f in files_of(p)]
        for f in drop:
            if os.path.isfile(f) and os.path.realpath(f) not in keep:
                fd = os.open(f, os.O_RDONLY); os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED); os.close(fd)
        for f in warm: subprocess.run(["cat", f], stdout=subprocess.DEVNULL)
    res = {"dataset": ds, "threads": a.threads, "reps": a.reps, "duckdb": duckdb.__version__, "started": time.strftime("%F %T"),
           "loadavg_start": os.getloadavg(), "cold": a.cold, "warm_bytes": sum(os.path.getsize(f) for f in warm), "runs": {}}

    def run(s, q):
        types, exp = expected(q, dsdir)
        if s in cons:
            sql = open(f"{PILOT}/queries/{q}.sql").read()
            t0 = time.perf_counter(); rows = cons[s].execute(sql).fetchall(); dt = time.perf_counter() - t0
            return dt, compare(types, exp, [[fmt(v) for v in r] for r in rows])[0], {}
        if s == "agent_store":
            exe, arg = f"{X}/e2_query/agents/{q}/{q}", store
        elif s == "agent_fast":      # round 3 / B1: first-correct programs
            exe, arg = f"{X}/e2fast/agents/{q}/{q}", store
        else:
            exe, arg = f"{PILOT}/agents/{q}/{q}_csv", f"{dsdir}/csv"
        if not os.path.exists(exe): return None, "MISSING", {}
        t0 = time.perf_counter()
        p = subprocess.Popen([exe, arg, str(a.threads)], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        out, err = p.communicate(); dt = time.perf_counter() - t0
        if p.returncode != 0: return dt, f"EXIT{p.returncode}", {"stderr": err.decode(errors="replace")[:300]}
        rows = [ln.split("|") for ln in out.decode().split("\n") if ln]
        v, why = compare(types, exp, rows)
        return dt, v, ({"why": why} if why else {})

    for q in queries:
        res["runs"][q] = {s: {"times": [], "verdicts": []} for s in systems}
        for rep in range(0 if a.cold else -1, a.reps):
            for s in systems:
                dt, v, extra = run(s, q)
                if rep >= 0 and dt is not None:
                    r = res["runs"][q][s]; r["times"].append(round(dt, 5)); r["verdicts"].append(v); r.update(extra)
        print(q, "  ".join(f"{s}={statistics.median(r['times']) * 1000:.1f}ms[{','.join(sorted(set(r['verdicts'])))}]"
                           for s, r in res["runs"][q].items() if r["times"]), flush=True)
        res["loadavg_end"] = os.getloadavg()
        json.dump(res, open(a.out, "w"), indent=1)


if __name__ == "__main__":
    main()
