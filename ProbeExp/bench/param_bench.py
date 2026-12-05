#!/usr/bin/env python3
"""Round 4 / P1: time the parameterized programs against DuckDB (prepared statements) and the stronger baselines.
   param_bench.py --dataset sf10 --threads 32 --out results/p1_sf10_t32.json [--nparams 8] [--systems ...]
Parameter sets: the default set (the TPC-H validation values, same as rounds 2-3) plus N sets drawn from the TPC-H
substitution-parameter domains (dates, discounts, segments, colours, quantities), i.e. what "the same template with
different parameters" means for this benchmark.
Systems
   duck_native   DuckDB, native storage, prepared statement with the parameters
   agent_param   the parameterized agent programs (param/agents)              ./qNN store threads p1..pn
   agent_const   the round-2 programs with constants compiled in             (default parameter set only)
   duck_wide     DuckDB on the denormalised, date-sorted table               (default set only; bench/build_duck_wide.py)
Every answer is checked against DuckDB native on the normal schema."""
import argparse, glob, json, math, os, random, statistics as st, subprocess, sys, time
import duckdb

X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
PILOT = os.path.abspath(f"{X}/../pilot")
sys.path.insert(0, f"{X}/param"); sys.path.insert(0, f"{PILOT}/bench")
import importlib.util

def dbfile(p):
    """the copy of a DuckDB file written by the release under test (DUCK_FILE_SUFFIX=.v2 -> x.v2.duckdb), if it exists"""
    v = os.environ.get("DUCK_FILE_SUFFIX")
    q = p[:-len(".duckdb")] + v + ".duckdb" if v else p
    return q if v and os.path.exists(q) else p

def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path); m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m); return m
po = _load("po", f"{X}/param/oracle.py"); pc = _load("pc", f"{X}/param/check.py")
Q = ["q01", "q06", "q03", "q09", "q18"]
DEFAULT = json.load(open(f"{X}/param/params.json"))
SEGMENTS = ["AUTOMOBILE", "BUILDING", "FURNITURE", "MACHINERY", "HOUSEHOLD"]
COLORS = ["almond", "antique", "aquamarine", "azure", "beige", "bisque", "black", "blanched", "blue", "blush", "brown", "burlywood",
          "chartreuse", "chiffon", "chocolate", "coral", "cornflower", "cream", "cyan", "dark", "deep", "dim", "dodger", "drab",
          "firebrick", "floral", "forest", "frosted", "gainsboro", "ghost", "goldenrod", "green", "grey", "honeydew", "hot", "indian",
          "ivory", "khaki", "lace", "lavender", "lawn", "lemon", "light", "lime", "linen", "magenta", "maroon", "medium", "metallic",
          "midnight", "mint", "misty", "moccasin", "navajo", "navy", "olive", "orange", "orchid", "pale", "papaya", "peach", "peru",
          "pink", "plum", "powder", "puff", "purple", "red", "rose", "rosy", "royal", "saddle", "salmon", "sandy", "seashell",
          "sienna", "sky", "slate", "smoke", "snow", "spring", "steel", "tan", "thistle", "tomato", "turquoise", "violet", "wheat",
          "white", "yellow"]


def tpch_params(q, rnd):
    """one parameter set from the TPC-H substitution domains"""
    import datetime
    if q == "q01": return [(datetime.date(1998, 12, 1) - datetime.timedelta(days=rnd.randint(60, 120))).isoformat()]
    if q == "q06":
        y = rnd.randint(1993, 1997); d = rnd.randint(2, 9)
        return [f"{y}-01-01", f"{y + 1}-01-01", f"0.{d - 1:02d}", f"0.{d + 1:02d}", str(rnd.choice([24, 25]))]
    if q == "q03":
        d = f"1995-03-{rnd.randint(1, 31):02d}"; return [rnd.choice(SEGMENTS), d, d]
    if q == "q09": return [rnd.choice(COLORS)]
    if q == "q18": return [str(rnd.randint(312, 315))]


def files_of(p):
    return [p] if os.path.isfile(p) else [f for f in glob.glob(f"{p}/**", recursive=True) if os.path.isfile(f)]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", required=True); ap.add_argument("--threads", type=int, default=32); ap.add_argument("--out", required=True)
    ap.add_argument("--nparams", type=int, default=8); ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--systems", default="duck_native,agent_param,agent_const,duck_wide")
    a = ap.parse_args()
    ds = a.dataset; dsdir = f"{PILOT}/data/{ds}"; store = f"{X}/stores/agent_{ds}"; systems = a.systems.split(",")
    con = duckdb.connect(dbfile(f"{dsdir}/tpch.duckdb"), read_only=True); con.execute(f"SET threads={a.threads}")
    wide = None
    if "duck_wide" in systems and os.path.exists(f"{X}/stores/duck_wide_{ds}.duckdb"):
        wide = duckdb.connect(dbfile(f"{X}/stores/duck_wide_{ds}.duckdb"), read_only=True); wide.execute(f"SET threads={a.threads}")
    for f in files_of(store) + [os.path.realpath(dbfile(f"{dsdir}/tpch.duckdb"))] + ([dbfile(f"{X}/stores/duck_wide_{ds}.duckdb")] if wide else []):
        subprocess.run(["cat", f], stdout=subprocess.DEVNULL)
    rnd = random.Random(20261121)
    res = {"dataset": ds, "threads": a.threads, "loadavg_start": os.getloadavg(), "started": time.strftime("%F %T"), "runs": {}}

    def timed(fn):
        fn(); ts = []; out = None
        for _ in range(a.reps):
            t0 = time.perf_counter(); out = fn(); ts.append(time.perf_counter() - t0)
        return st.median(ts), out

    def prog(exe, args):
        def f():
            p = subprocess.run([exe] + args, capture_output=True)
            return None if p.returncode != 0 else [ln.split("|") for ln in p.stdout.decode().split("\n") if ln != ""]
        return f

    for q in Q:
        sets = [DEFAULT[q]["default"]] + [tpch_params(q, rnd) for _ in range(a.nparams)]
        sql = open(f"{X}/param/queries/{q}.sql").read(); R = res["runs"][q] = []
        for i, ps in enumerate(sets):
            # reference answer from the timed connection itself: a second connection to the same file would share the
            # database instance, and its `SET threads` would silently change the thread count of the timed one
            cur = con.execute(sql, ps); types = [str(d[1]) for d in cur.description]
            exp = [[po.fmt(v) for v in r] for r in cur.fetchall()]
            entry = {"params": ps, "default": i == 0, "t": {}, "ok": {}}
            def rec(name, t, rows):
                entry["t"][name] = t; entry["ok"][name] = rows is not None and pc.compare(types, exp, rows)[0] == "EXACT"
            if "duck_native" in systems:
                t, rows = timed(lambda: [[po.fmt(v) for v in r] for r in con.execute(sql, ps).fetchall()]); rec("duck_native", t, rows)
            if "agent_param" in systems:
                t, rows = timed(prog(f"{X}/param/agents/{q}/{q}", [store, str(a.threads)] + ps)); rec("agent_param", t, rows)
            if "agent_m2" in systems:        # second, independent generation with another model (param_m2/agents)
                t, rows = timed(prog(f"{X}/param_m2/agents/{q}/{q}", [store, str(a.threads)] + ps)); rec("agent_m2", t, rows)
            if i == 0 and "agent_const" in systems:
                t, rows = timed(prog(f"{X}/e2_query/agents/{q}/{q}", [store, str(a.threads)]))
                norm = None if rows is None else [["NULL" if f == "None" else f for f in r] for r in rows]; rec("agent_const", t, norm)
            if i == 0 and wide is not None:
                wsql = open(f"{X}/bench/wide_queries/{q}.sql").read()
                t, rows = timed(lambda: [[po.fmt(v) for v in r] for r in wide.execute(wsql).fetchall()]); rec("duck_wide", t, rows)
            R.append(entry)
        d = R[0]; rest = R[1:]
        gm = lambda xs: math.exp(sum(map(math.log, xs)) / len(xs))
        line = f"{q} default: " + "  ".join(f"{k}={v * 1000:.1f}ms{'' if d['ok'][k] else '[WRONG]'}" for k, v in d["t"].items())
        if rest and "agent_param" in systems:
            line += (f" | {len(rest)} TPC-H param sets: duck={gm([e['t']['duck_native'] for e in rest]) * 1000:.1f}ms "
                     f"agent={gm([e['t']['agent_param'] for e in rest]) * 1000:.1f}ms"
                     + (f" m2={gm([e['t']['agent_m2'] for e in rest]) * 1000:.1f}ms" if "agent_m2" in systems else "")
                     + f" all_ok={all(all(e['ok'].values()) for e in rest)}")
        print(line, flush=True)
        res["loadavg_end"] = os.getloadavg(); json.dump(res, open(a.out, "w"), indent=1)


if __name__ == "__main__":
    main()
