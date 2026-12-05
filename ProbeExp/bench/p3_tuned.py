#!/usr/bin/env python3
"""Control for the pump-telemetry workload: DuckDB with the advantage the agent's store has, as build_duck_wide.py
gives it on TPC-H. The store resolves the foreign keys while loading (dense keys: a join is an array index), so DuckDB
gets them resolved while loading too: one table `wide` = reading joined with its pump and site, in the store's row order
(r_day, r_id), with the firmware major version as a stored column, and `service_wide` = service with the site of its
pump. Queries: bench/wide_queries_pumps/.
   .venv/bin/python bench/p3_tuned.py build [--dataset s10]
   .venv/bin/python bench/p3_tuned.py time  [--dataset s10] [--nrand 8] [--reps 5] [--out results/p3_tuned_s10.json]
time: one session, 32 threads, the default and --nrand workload parameter sets of p3_bench.py. DuckDB (PREPARE once +
EXECUTE, one connection per file) on the plain schema (both database files, the faster per template is the reference,
as everywhere) and on the wide tables, against every program of both harnesses as a whole process. Every result of
the wide queries is compared with the plain query's."""
import argparse, json, math, os, random, statistics as st, subprocess, sys, time

X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p3_bench as B                                                 # noqa: E402  (sets up the frozen runtime and the data sets)
import duckdb                                                        # noqa: E402
from agentdb.executor import fmt                                    # noqa: E402

gm = lambda xs: math.exp(sum(math.log(x) for x in xs) / len(xs))
Q = ["u1", "u2", "u3", "u4", "u5"]
WIDE_SQL = {q: open(f"{X}/bench/wide_queries_pumps/{q}.sql").read().strip().rstrip(";") for q in Q}


def wide_file(name): return f"{B.B3}/data/{name}/pumps_wide.duckdb"


def build(name):
    src, dst = f"{B.B3}/data/{name}/pumps.duckdb", wide_file(name)
    for f in (dst, dst + ".wal"):
        if os.path.exists(f): os.remove(f)
    con = duckdb.connect(dst); con.execute("SET threads=32"); con.execute(f"ATTACH '{src}' AS s (READ_ONLY)")
    t0 = time.perf_counter()
    con.execute("""CREATE TABLE wide AS
      SELECT r.r_id, r.r_pump, r.r_day, r.r_minute, r.r_flow, r.r_pressure, r.r_power, r.r_state, r.r_note,
             p.p_site, p.p_model, p.p_installed, split_part(p.p_fw, '.', 1) AS fw_major, s.s_region
      FROM s.reading r JOIN s.pump p ON r.r_pump = p.p_id JOIN s.site s ON p.p_site = s.s_id
      ORDER BY r.r_day, r.r_id""")
    con.execute("CREATE TABLE service_wide AS SELECT v.*, p.p_site FROM s.service v JOIN s.pump p ON v.v_pump = p.p_id ORDER BY v.v_id")
    for t in ("site", "pump", "service"): con.execute(f"CREATE TABLE {t} AS SELECT * FROM s.{t}")
    n = con.execute("SELECT count(*) FROM wide").fetchone()[0]
    con.execute("CHECKPOINT"); con.close()
    print(f"{name}: wide table of {n:,} rows built in {time.perf_counter() - t0:.1f} s with DuckDB {duckdb.__version__}, "
          f"{os.path.getsize(dst) / 1e9:.2f} GB (plain schema: {os.path.getsize(src) / 1e9:.2f} GB)")


def timed(call, reps):
    call(); ts = []
    for _ in range(reps):
        t0 = time.perf_counter(); call(); ts.append(time.perf_counter() - t0)
    return st.median(ts)


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("mode", choices=("build", "time")); ap.add_argument("--dataset", default="s10")
    ap.add_argument("--nrand", type=int, default=8); ap.add_argument("--reps", type=int, default=5); ap.add_argument("--out")
    ap.add_argument("--gen", default=f"{X}/results/p3cmp_gen.json")
    a = ap.parse_args()
    if a.mode == "build": return build(a.dataset)
    name = a.dataset; store, _ = B.DATA[name]
    plain = {"orig": f"{B.B3}/data/{name}/pumps.duckdb", "v2": f"{B.B3}/data/{name}/pumps.v2.duckdb"}
    plain = {k: f for k, f in plain.items() if os.path.exists(f)}
    files = {**plain, "wide": wide_file(name)}
    for f in list(files.values()) + [os.path.join(dp, x) for dp, _, fs in os.walk(store) for x in fs]:
        subprocess.run(["cat", f], stdout=subprocess.DEVNULL)                       # page cache
    cons = {}
    for k, f in files.items():
        cons[k] = duckdb.connect(f, read_only=True); cons[k].execute("SET threads=32")
    T = B.Templates(); T.load_builtin("pumps"); tm = {t.builtin: t for t in T.all()}
    gen = json.load(open(a.gen)); progs = B.programs(gen); harness = {r["run"]: r["harness"] for r in gen["runs"]}
    ref = B.Reference(); rnd = random.Random(20261123)
    res = {"dataset": name, "reps": a.reps, "threads": 32, "duckdb": duckdb.__version__, "files": files, "started": time.strftime("%F %T"),
           "loadavg_start": os.getloadavg(), "templates": {}}
    lit = lambda v: str(v) if isinstance(v, int) else "'" + str(v).replace("'", "''") + "'"
    for q in Q:
        t = tm[q]; sets = [t.defaults()] + B.workload_sets(q, cons[next(iter(plain))], rnd, a.nrand); R = res["templates"][q] = {"sets": []}
        for k in plain: cons[k].execute(f"PREPARE pq AS {t.sql.strip().rstrip(';')}")
        cons["wide"].execute(f"PREPARE pq AS {WIDE_SQL[q]}")
        for i, ps in enumerate(sets):
            args = [int(v) if p["type"] == "int" else v for p, v in zip(t.params, ps)]
            call = f"EXECUTE pq({', '.join(lit(v) for v in args)})"
            exp, _ = ref.run(t, ps, f"p3_{name}", 32)
            got = [[fmt(v) for v in r] for r in cons["wide"].execute(call).fetchall()]
            e = {"params": ps, "default": i == 0, "rows": len(exp), "t": {}, "ok": {"wide": B.compare(t.types, exp, got)[0] == "EXACT"}}
            for k, con in cons.items(): e["t"][k] = timed(lambda: con.execute(call).fetchall(), a.reps)
            for pr in (p for p in progs if p["template"] == q):
                key = f"{pr['run']}/{pr['tier']}"; B.run_program(pr["binary"], store, 32, ps); ts = []
                for _ in range(a.reps):
                    rc, rows, err, dt = B.run_program(pr["binary"], store, 32, ps); ts.append(dt)
                e["t"][key] = st.median(ts); e["ok"][key] = rc == 0 and B.compare(t.types, exp, rows)[0] == "EXACT"
            R["sets"].append(e)
        for con in cons.values(): con.execute("DEALLOCATE pq")
        # per template: geometric mean over the random sets (the default set is left out, as in the other sessions)
        S = [x for x in R["sets"] if not x["default"]]
        g = lambda key: gm([x["t"][key] for x in S])
        R["duck_ms"] = min(g(k) for k in plain) * 1000; R["wide_ms"] = g("wide") * 1000
        R["wide_exact"] = all(x["ok"]["wide"] for x in R["sets"]); R["programs_exact"] = all(v for x in R["sets"] for k, v in x["ok"].items() if k != "wide")
        for h in ("cc", "mini"):
            first = sorted(g(f"{pr['run']}/quick") * 1000 for pr in progs if pr["template"] == q and pr["tier"] == "quick" and harness[pr["run"]] == h)
            opt = [g(f"{pr['run']}/optimized") * 1000 for pr in progs if pr["template"] == q and pr["tier"] == "optimized" and harness[pr["run"]] == h]
            R[h] = {"first_ms": first, "opt_ms": opt[0] if opt else None}
        res["loadavg_end"] = os.getloadavg()
        print(f"{q}: DuckDB {R['duck_ms']:.2f} ms, wide {R['wide_ms']:.2f} ms ({R['duck_ms'] / R['wide_ms']:.2f}x, exact {R['wide_exact']}); "
              f"cc first {', '.join(f'{x:.2f}' for x in R['cc']['first_ms'])} opt {R['cc']['opt_ms']:.2f}; "
              f"mini first {', '.join(f'{x:.2f}' for x in R['mini']['first_ms'])} opt {R['mini']['opt_ms']:.2f}; programs exact {R['programs_exact']}", flush=True)
    geo = res["geo"] = {}
    for h in ("cc", "mini"):
        for base in ("duck", "wide"):
            geo[f"{h}_first_over_{base}"] = gm([res["templates"][q][f"{base}_ms"] / st.median(res["templates"][q][h]["first_ms"]) for q in Q])
            geo[f"{h}_opt_over_{base}"] = gm([res["templates"][q][f"{base}_ms"] / res["templates"][q][h]["opt_ms"] for q in Q])
    geo["wide_over_duck"] = gm([res["templates"][q]["duck_ms"] / res["templates"][q]["wide_ms"] for q in Q])
    out = a.out or f"{X}/results/p3_tuned_{name}.json"
    json.dump(res, open(out, "w"), indent=1)
    print({k: round(v, 2) for k, v in geo.items()}); print("wrote", out)


if __name__ == "__main__":
    main()
