#!/usr/bin/env python3
"""P3: independent check and timing of the pump-telemetry programs the runtime produced (results/p3_gen.json).
   p3_bench.py correct --out results/p3_correct.json [--datasets ...] [--nrand 6]
   p3_bench.py time    --out results/p3_time_s10.json [--dataset s10] [--nrand 8] [--reps 5]
correct: every cached program (tier quick / optimized of every run) on every data set, for the default parameters, the
         two edge sets, random sets from the declared domains and sets derived from the data set itself, at 1 and 32
         threads. Outcome per run: EXACT / REFUSED (exit 3) / WRONG / CRASH / SKIPPED (DuckDB rejects the values), plus
         the PATH lines the program printed.
time:    DuckDB (one connection; `duck` = PREPARE once + EXECUTE, `duck_adhoc` = execute(sql, params)) against each
         program as a whole process, median of --reps, default + random parameter sets, at 32 and 1 threads."""
import argparse, json, os, random, statistics as st, subprocess, sys, time

X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
ROOT = os.path.dirname(X); B3 = f"{X}/b3_pumps"
os.environ.setdefault("AGENTDB_ROOT", ROOT); os.environ.setdefault("AGENTDB_VAR", f"{X}/stores/p3_bench_var")
sys.path.insert(0, f"{B3}/p3_runtime")        # the runtime code as it was when the programs were generated
from agentdb import config as cfg                                   # noqa: E402
from agentdb.executor import Reference                              # noqa: E402
from agentdb.templates import Templates, param_sets                 # noqa: E402
from agentdb.verifier import compare, parse_paths, run_program      # noqa: E402

DATA = {"s1": (f"{B3}/stores/agent_s1", f"{B3}/data/s1/pumps.duckdb"), "s10": (f"{B3}/stores/agent_s10", f"{B3}/data/s10/pumps.duckdb"),
        "s1_shuf": (f"{B3}/stores/agent_s1_shuf", f"{B3}/data/s1_shuf/pumps.duckdb")}
for v in ("fresh", "sparse", "wide", "strings", "tiny", "single", "noservice"):
    DATA[v] = (f"{B3}/test/stores/{v}", f"{B3}/test/data/{v}/pumps.duckdb")
def dbfile(p):
    v = os.environ.get("DUCK_FILE_SUFFIX"); q = p[:-len(".duckdb")] + v + ".duckdb" if v else p
    return q if v and os.path.exists(q) else p


DATA = {k: (s, dbfile(d)) for k, (s, d) in DATA.items()}
for name, (store, db) in DATA.items():
    cfg.DATASETS[f"p3_{name}"] = {"family": "pumps", "dev": False, "label": name, "store_dir": store, "reference_db": db}


def programs(gen):
    out = []
    for run in gen["runs"]:
        for tier in ("quick", "optimized"):
            p = os.path.join(run["var"], "cache", run.get("template_id", ""), tier, "program")
            if os.path.isfile(p): out.append({"run": run["run"], "template": run["template"], "rep": run["rep"], "tier": tier, "binary": p})
    return out


def derived(q, con, rnd, n):
    """parameter sets built from values that occur in this data set"""
    one = lambda sql: con.execute(sql).fetchone()
    pick = lambda sql: [r[0] for r in con.execute(sql).fetchall()]
    dmin, dmax = one("SELECT min(r_day)::VARCHAR, max(r_day)::VARCHAR FROM reading")
    days = pick("SELECT DISTINCT r_day::VARCHAR FROM reading USING SAMPLE 40 ROWS") or [dmin]
    two = lambda: sorted(rnd.sample(days, 2)) if len(days) > 1 else [days[0], days[0]]
    sets = []
    for _ in range(n):
        if q == "u1": sets.append([rnd.choice(pick("SELECT DISTINCT r_state FROM reading LIMIT 200")), *two()])
        elif q == "u2":
            m = rnd.choice(pick("SELECT DISTINCT p_model FROM pump LIMIT 400")); k = rnd.choice(pick("SELECT DISTINCT v_kind FROM service LIMIT 400") or ["REPAIR"])
            q1 = lambda col, tab: one(f"SELECT quantile_disc({col}, {rnd.random():.3f})::VARCHAR FROM {tab}")[0]
            sets.append([m[:rnd.randint(0, len(m))], q1("p_installed", "pump"), q1("r_pressure", "reading"), k, q1("v_cost", "service") or "0.00"])
        elif q == "u3":
            soils = pick("SELECT DISTINCT s_soil FROM site LIMIT 100")
            sets.append([one(f"SELECT quantile_disc(v_day, {rnd.random():.3f})::VARCHAR FROM service")[0] or "2025-01-01", rnd.choice(soils), rnd.choice(soils)])
        elif q == "u4": sets.append([str(rnd.choice(pick("SELECT s_id FROM site USING SAMPLE 20 ROWS"))), *two()])
        elif q == "u5":
            note = rnd.choice(pick("SELECT DISTINCT r_note FROM reading USING SAMPLE 2000 ROWS LIMIT 300")); a = rnd.randint(0, max(0, len(note) - 1))
            sets.append([note[a:a + rnd.randint(1, 6)], rnd.choice(days)])
    return sets


def workload_sets(q, con, rnd, n):
    """Parameter sets as a dashboard would send them (for timing): values that occur, non-empty ranges."""
    import datetime
    d0, d1 = con.execute("SELECT min(r_day), max(r_day) FROM reading").fetchone()
    sites = [r[0] for r in con.execute("SELECT s_id FROM site USING SAMPLE 200 ROWS").fetchall()]
    span = (d1 - d0).days
    def rng(lo, hi):                              # a day range of lo..hi days inside the data
        ln = rnd.randint(lo, hi); a = d0 + datetime.timedelta(days=rnd.randint(0, max(0, span - ln)))
        return [a.isoformat(), (a + datetime.timedelta(days=ln)).isoformat()]
    day = lambda a, b: (datetime.date.fromisoformat(a) + datetime.timedelta(days=rnd.randint(0, (datetime.date.fromisoformat(b) - datetime.date.fromisoformat(a)).days))).isoformat()
    out = []
    for _ in range(n):
        if q == "u1": out.append([rnd.choice("RRRIFM"), *rng(30, 365)])
        elif q == "u2": out.append([rnd.choice(["HX-", "AQ-", "TR-", "VK-", "MZ-", "PL-", "BX-", "SN-", "CR-", "GL-"]), day("2014-01-01", "2022-12-31"),
                                    f"{rnd.uniform(300, 470):.2f}", rnd.choice(["INSPECT", "REPAIR", "REPLACE", "CALIBRATE", "FLUSH"]), f"{rnd.uniform(500, 3500):.2f}"])
        elif q == "u3": out.append([day("2023-01-01", "2025-06-30"), *rnd.sample(["C", "L", "S", "P"], 2)])
        elif q == "u4": out.append([str(rnd.choice(sites)), *rng(7, 90)])
        elif q == "u5": out.append([rnd.choice(["sensor", "spike", "manual", "valve 3", "low", "outage", "clog", "tariff", "über", "manuel", "vibration"]), day(d0.isoformat(), d1.isoformat())])
    return out


def sets_for(t, name, ref, rnd, nrand):
    con = ref._con(f"p3_{name}")["con"]
    out = param_sets(t, 2 + nrand, seed=17)                       # default, low edges, high edges, random from the domains
    for s in derived(t.builtin, con, rnd, nrand):
        s = [str(x) for x in s]
        if s not in out: out.append(s)
    return out


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("mode"); ap.add_argument("--out", required=True)
    ap.add_argument("--gen", default=f"{X}/results/p3_gen.json"); ap.add_argument("--datasets", default=",".join(DATA))
    ap.add_argument("--dataset", default="s10"); ap.add_argument("--nrand", type=int, default=6); ap.add_argument("--reps", type=int, default=5)
    a = ap.parse_args()
    T = Templates(); T.load_builtin("pumps"); tm = {t.builtin: t for t in T.all()}
    progs = programs(json.load(open(a.gen))); ref = Reference(); rnd = random.Random(20261123)
    if a.mode == "correct":
        res = {"programs": len(progs), "runs": [], "counts": {}}
        for name in a.datasets.split(","):
            store, db = DATA[name]
            if not (os.path.isdir(store) and os.path.isfile(db)): print("skip", name, "(missing)"); continue
            for q, t in tm.items():
                for ps in sets_for(t, name, ref, rnd, a.nrand):
                    try: exp, _ = ref.run(t, ps, f"p3_{name}", 32)
                    except Exception as e:
                        res["runs"].append({"dataset": name, "template": q, "params": ps, "verdict": "SKIPPED", "why": str(e)[:120]}); continue
                    for pr in (p for p in progs if p["template"] == q):
                        for th in (1, 32):
                            rc, rows, err, dt = run_program(pr["binary"], store, th, ps)
                            if rc == 0: v, why = compare(t.types, exp, rows); v = "EXACT" if v == "EXACT" else "WRONG"
                            elif rc == 3: v, why = "REFUSED", err[-200:]
                            else: v, why = "CRASH", f"exit {rc}: {err[-200:]}"
                            res["runs"].append({"dataset": name, "template": q, "run": pr["run"], "tier": pr["tier"], "threads": th, "params": ps,
                                                "verdict": v, "why": why[:200], "paths": parse_paths(err), "rows": len(exp)})
            c = {}
            for r in res["runs"]:
                if r["dataset"] == name: c[r["verdict"]] = c.get(r["verdict"], 0) + 1
            res["counts"][name] = c; print(name, c, flush=True); json.dump(res, open(a.out, "w"), indent=1)
        tot = {}
        for r in res["runs"]:
            if "run" in r: tot[r["verdict"]] = tot.get(r["verdict"], 0) + 1
        res["total"] = tot; json.dump(res, open(a.out, "w"), indent=1); print("TOTAL", tot)
        bad = [r for r in res["runs"] if r["verdict"] in ("WRONG", "CRASH")]
        for r in bad[:12]: print("  ", r["verdict"], r["dataset"], r["run"], r["tier"], r["threads"], r["params"], r["why"][:120])
    else:
        name = a.dataset; store, db = DATA[name]
        for f in [db] + [os.path.join(dp, f) for dp, _, fs in os.walk(store) for f in fs]: subprocess.run(["cat", f], stdout=subprocess.DEVNULL)
        con = ref._con(f"p3_{name}")["con"]
        import duckdb as _d
        res = {"dataset": name, "reps": a.reps, "duckdb": _d.__version__, "duckdb_file": db, "loadavg_start": os.getloadavg(), "started": time.strftime("%F %T"), "templates": {}}
        for q, t in tm.items():
            sets = [t.defaults()] + workload_sets(q, con, rnd, a.nrand); R = res["templates"][q] = {"sets": []}
            con.execute(f"PREPARE p3q AS {t.sql.strip().rstrip(';')}")
            for i, ps in enumerate(sets):
                args = [int(v) if p["type"] == "int" else v for p, v in zip(t.params, ps)]
                e = {"params": ps, "default": i == 0, "t": {}, "ok": {}}
                try: exp, _ = ref.run(t, ps, f"p3_{name}", 32)
                except Exception as ex: e["skipped"] = str(ex)[:100]; R["sets"].append(e); continue
                e["rows"] = len(exp)
                for th in (32, 1):
                    con.execute(f"SET threads={th}"); ref._con(f"p3_{name}")["threads"] = th
                    lits = ", ".join(str(v) if isinstance(v, int) else "'" + str(v).replace("'", "''") + "'" for v in args)
                    for label, call in (("duck", lambda: con.execute(f"EXECUTE p3q({lits})").fetchall()), ("duck_adhoc", lambda: con.execute(t.sql, args).fetchall())):
                        call(); ts = []
                        for _ in range(a.reps): t0 = time.perf_counter(); call(); ts.append(time.perf_counter() - t0)
                        e["t"][f"{label}@{th}"] = st.median(ts)
                    for pr in (p for p in progs if p["template"] == q):
                        key = f"{pr['run']}/{pr['tier']}@{th}"; run_program(pr["binary"], store, th, ps); ts = []
                        for _ in range(a.reps):
                            rc, rows, err, dt = run_program(pr["binary"], store, th, ps); ts.append(dt)
                        e["t"][key] = st.median(ts); e["ok"][key] = rc == 0 and compare(t.types, exp, rows)[0] == "EXACT"
                R["sets"].append(e)
            con.execute("DEALLOCATE p3q")
            res["loadavg_end"] = os.getloadavg(); json.dump(res, open(a.out, "w"), indent=1); print(q, len(R["sets"]), "sets timed", flush=True)


if __name__ == "__main__":
    main()
