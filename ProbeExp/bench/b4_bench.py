#!/usr/bin/env python3
"""B4 (real data: ClickBench hits): agent store and programs vs DuckDB.
   b4_bench.py queries --dataset h10 --threads 32 --out results/b4q_h10_t32.json [--nparams 8]
   b4_bench.py load    --dataset h10 --threads 32 --out results/b4load_h10_t32.json
queries: every template with its default parameters and N random parameter sets; DuckDB runs the same prepared statement
on its native table. The reference answer comes from the timed connection (a second connection to the same file would
share the instance and its thread setting).
load: the agent's ./load (which fsyncs what it writes) vs DuckDB building a database file from (a) a Parquet file with the
same rows and (b) a CSV file in DuckDB's own dialect, both written by DuckDB beforehand. DuckDB cannot read the raw
text file itself (bare carriage returns inside fields)."""
import argparse, glob, json, math, os, random, shutil, statistics as st, subprocess, sys, time
import duckdb

X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
B = f"{X}/b4_hits"
import importlib.util

def dbfile(p):
    """the copy of a DuckDB file written by the release under test (DUCK_FILE_SUFFIX=.v2 -> x.v2.duckdb), if it exists"""
    v = os.environ.get("DUCK_FILE_SUFFIX")
    q = p[:-len(".duckdb")] + v + ".duckdb" if v else p
    return q if v and os.path.exists(q) else p

def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path); m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m); return m
orc = _load("b4o", f"{B}/oracle.py"); chk = _load("b4c", f"{B}/check.py")
DEFAULT = json.load(open(f"{B}/params.json"))
Q = ["h1", "h2", "h3", "h4", "h5"]


def rand_params(q, rnd):
    day = lambda: f"2013-07-{rnd.randint(1, 31):02d}"
    if q == "h1": a, b = sorted([day(), day()]); return [a, b]
    if q == "h2": return [str(rnd.choice([2, 3, 4, 9, 13, 14, 1, 7]))]
    if q == "h3": return [rnd.choice(["google", "yandex", "mail", "http://", ".ru/", "video", "?", "search", "vk.com", "news", "auto", "=1"])]
    if q == "h4": a, b = sorted([day(), day()]); return [str(rnd.choice([3922, 1483, 5822, 62, 38, 1095, 59, 52])), a, b]
    return []


def files_of(p):
    return [p] if os.path.isfile(p) else [f for f in glob.glob(f"{p}/**", recursive=True) if os.path.isfile(f)]


def queries(a):
    ds = f"{B}/data/{a.dataset}"; store = f"{B}/stores/agent_{a.dataset}"
    con = duckdb.connect(dbfile(f"{ds}/hits.duckdb"), read_only=True); con.execute(f"SET threads={a.threads}")
    for f in files_of(store) + [dbfile(f"{ds}/hits.duckdb")]: subprocess.run(["cat", f], stdout=subprocess.DEVNULL)
    rnd = random.Random(20261121)
    res = {"dataset": a.dataset, "threads": a.threads, "loadavg_start": os.getloadavg(), "started": time.strftime("%F %T"), "runs": {}}

    def duck(sql, ps):
        desc = con.execute(sql, ps).description
        return con.execute(sql, ps).fetchall()

    def reference(sql, ps):
        desc = con.execute(sql, ps).description; types = [str(d[1]) for d in desc]
        cols = ", ".join(f'encode("{d[0]}") AS "{d[0]}"' if str(d[1]) in ("VARCHAR", "STRING") else f'"{d[0]}"' for d in desc)
        rows = con.execute(f"SELECT {cols} FROM ({sql.strip().rstrip(';')}) AS t", ps).fetchall()
        return types, [[orc.fmt(v) for v in r] for r in rows]

    for q in Q:
        exe = f"{B}/q_agents/{q}/{q}"; sql = open(f"{B}/queries/{q}.sql").read(); R = res["runs"][q] = []
        sets = [DEFAULT[q]["default"]] + ([rand_params(q, rnd) for _ in range(a.nparams)] if DEFAULT[q]["default"] else [])
        for i, ps in enumerate(sets):
            types, exp = reference(sql, ps)
            e = {"params": ps, "default": i == 0, "t": {}, "ok": {}, "rows": len(exp)}
            con.execute(sql, ps).fetchall(); ts = []
            for _ in range(a.reps):
                t0 = time.perf_counter(); con.execute(sql, ps).fetchall(); ts.append(time.perf_counter() - t0)
            e["t"]["duck_native"] = st.median(ts); e["ok"]["duck_native"] = True
            if os.path.exists(exe):
                subprocess.run([exe, store, str(a.threads)] + ps, capture_output=True); ts = []; out = b""; rc = 0
                for _ in range(a.reps):
                    t0 = time.perf_counter(); p = subprocess.run([exe, store, str(a.threads)] + ps, capture_output=True)
                    ts.append(time.perf_counter() - t0); out, rc = p.stdout, p.returncode
                e["t"]["agent"] = st.median(ts)
                act = [ln.split(b"\t") for ln in out.split(b"\n") if ln != b""]
                v = chk.compare(types, exp, act) if rc == 0 else (f"EXIT{rc}", "")
                e["ok"]["agent"] = v[0] == "EXACT"; e["verdict"] = v[0]; e["why"] = v[1][:150]
            R.append(e)
        gm = lambda xs: math.exp(sum(map(math.log, xs)) / len(xs))
        d = R[0]
        line = f"{q} default {d['params']}: duck={d['t']['duck_native'] * 1000:.1f}ms" + (f" agent={d['t']['agent'] * 1000:.1f}ms [{d['verdict']}]" if "agent" in d["t"] else " agent=MISSING")
        if len(R) > 1 and "agent" in d["t"]:
            line += (f" | {len(R) - 1} random sets: duck={gm([e['t']['duck_native'] for e in R[1:]]) * 1000:.1f}ms "
                     f"agent={gm([e['t']['agent'] for e in R[1:]]) * 1000:.1f}ms all_exact={all(e['ok']['agent'] for e in R)} "
                     f"{[e['verdict'] + ':' + ' '.join(e['params']) for e in R if not e['ok']['agent']][:2]}")
        print(line, flush=True)
        res["loadavg_end"] = os.getloadavg(); json.dump(res, open(a.out, "w"), indent=1)


def load(a):
    ds = f"{B}/data/{a.dataset}"; work = f"{X}/stores/b4_work"; os.makedirs(work, exist_ok=True)
    pq, csv = f"{work}/{a.dataset}.parquet", f"{work}/{a.dataset}_duck.csv"
    src = duckdb.connect(f"{ds}/hits.duckdb", read_only=True)
    if not os.path.exists(pq): src.execute(f"COPY hits TO '{pq}' (FORMAT parquet)")
    csv_ok = True
    if not os.path.exists(csv):
        try: src.execute(f"COPY hits TO '{csv}' (FORMAT csv, HEADER true)")
        except Exception as e: csv_ok = False; print("DuckDB could not write CSV:", str(e)[:120])
    schema = src.execute("select column_name, data_type from information_schema.columns where table_name='hits' order by ordinal_position").fetchall()
    src.close()
    for f in [f"{ds}/csv/hits.tsv", pq] + ([csv] if csv_ok else []): subprocess.run(["cat", f], stdout=subprocess.DEVNULL)
    res = {"dataset": a.dataset, "threads": a.threads, "input_bytes": {"raw_tsv": os.path.getsize(f"{ds}/csv/hits.tsv"), "parquet": os.path.getsize(pq),
                                                                       "duck_csv": os.path.getsize(csv) if csv_ok and os.path.exists(csv) else None}, "runs": {}}
    coldef = "{" + ", ".join(f"'{c}': '{t}'" for c, t in schema) + "}"
    scripts = {"duck_from_parquet": f"CREATE TABLE hits AS SELECT * FROM read_parquet('{pq}')",
               "duck_from_csv": f"CREATE TABLE hits AS SELECT * FROM read_csv('{csv}', header=true, columns={coldef})"}
    for rep in range(a.reps):
        for s in ("agent", "duck_from_parquet", "duck_from_csv"):
            if s == "duck_from_csv" and not csv_ok: continue
            out = f"{work}/out_{s}" + ("" if s == "agent" else ".duckdb")
            for f in (out, out + ".wal"):
                if os.path.isdir(f): shutil.rmtree(f)
                elif os.path.exists(f): os.remove(f)
            subprocess.run(["sync"]); t0 = time.perf_counter()
            if s == "agent": p = subprocess.run([f"{B}/e1_agent/load", f"{ds}/csv", out, str(a.threads)], capture_output=True, text=True)
            else:
                code = (f"import duckdb\ncon = duckdb.connect({out!r})\ncon.execute('SET threads={a.threads}')\ncon.execute({scripts[s]!r})\n"
                        f"con.execute('CHECKPOINT')\ncon.close()\n")
                p = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
            dt = time.perf_counter() - t0
            size = sum(os.path.getsize(f) for f in files_of(out)) if os.path.exists(out) else None
            r = res["runs"].setdefault(s, {"wall_s": [], "bytes": [], "exit": [], "err": ""})
            r["wall_s"].append(round(dt, 3)); r["bytes"].append(size); r["exit"].append(p.returncode)
            if p.returncode != 0: r["err"] = (p.stderr or "")[-300:]
            print(rep, s, round(dt, 2), "s", size, "exit", p.returncode, (p.stderr or "")[-120:].replace("\n", " ") if p.returncode else "", flush=True)
            for f in (out, out + ".wal"):
                if os.path.isdir(f): shutil.rmtree(f)
                elif os.path.exists(f): os.remove(f)
    json.dump(res, open(a.out, "w"), indent=1)


ap = argparse.ArgumentParser(); ap.add_argument("mode"); ap.add_argument("--dataset", required=True); ap.add_argument("--threads", type=int, default=32)
ap.add_argument("--reps", type=int, default=3); ap.add_argument("--nparams", type=int, default=8); ap.add_argument("--out", required=True)
a = ap.parse_args(); queries(a) if a.mode == "queries" else load(a)
