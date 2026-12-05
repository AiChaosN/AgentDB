#!/usr/bin/env python3
"""B3 (familiarity): pump-telemetry queries U1-U3 and loading, agent vs DuckDB.
   b3_bench.py queries --dataset s10 --threads 32 --reps 5 --out results/b3q_s10_t32.json
   b3_bench.py load    --dataset s10 --threads 32 --reps 3 --out results/b3load_s10_t32.json"""
import argparse, glob, json, os, shutil, statistics as st, subprocess, sys, time
import duckdb
X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
B = f"{X}/b3_pumps"
sys.path.insert(0, f"{X}/../pilot/bench")
from oracle import fmt          # noqa: E402
from check import compare       # noqa: E402
import importlib.util
spec = importlib.util.spec_from_file_location("b3o", f"{B}/oracle.py"); b3o = importlib.util.module_from_spec(spec); spec.loader.exec_module(b3o)
TABLES = ["site", "pump", "reading", "service"]


def files(p): return [p] if os.path.isfile(p) else [f for f in glob.glob(f"{p}/**", recursive=True) if os.path.isfile(f)]


def queries(a):
    ds = f"{B}/data/{a.dataset}"; store = f"{B}/stores/agent_{a.dataset}"
    con = duckdb.connect(f"{ds}/pumps.duckdb", read_only=True); con.execute(f"SET threads={a.threads}")
    for f in files(f"{ds}/pumps.duckdb") + files(store): subprocess.run(["cat", f], stdout=subprocess.DEVNULL)
    res = {"dataset": a.dataset, "threads": a.threads, "loadavg_start": os.getloadavg(), "runs": {}}
    for q in ("u1", "u2", "u3"):
        types, exp = b3o.expected(q, ds); sql = open(f"{B}/queries/{q}.sql").read()
        r = res["runs"][q] = {"duck_native": {"times": [], "verdicts": []}, "agent_store": {"times": [], "verdicts": []}}
        for rep in range(-1, a.reps):
            t0 = time.perf_counter(); rows = con.execute(sql).fetchall(); dt = time.perf_counter() - t0
            v = compare(types, exp, [[fmt(x) for x in row] for row in rows])[0]
            if rep >= 0: r["duck_native"]["times"].append(dt); r["duck_native"]["verdicts"].append(v)
            t0 = time.perf_counter()
            p = subprocess.run([f"{B}/q_agents/{q}/{q}", store, str(a.threads)], capture_output=True); dt = time.perf_counter() - t0
            v = compare(types, exp, [ln.split("|") for ln in p.stdout.decode().split("\n") if ln])[0] if p.returncode == 0 else f"EXIT{p.returncode}"
            if rep >= 0: r["agent_store"]["times"].append(dt); r["agent_store"]["verdicts"].append(v)
        print(q, {s: (round(st.median(x["times"]) * 1000, 2), sorted(set(x["verdicts"]))) for s, x in r.items()}, flush=True)
    json.dump(res, open(a.out, "w"), indent=1)


def load(a):
    ds = f"{B}/data/{a.dataset}"; csv = f"{ds}/csv"
    for t in TABLES: subprocess.run(["cat", f"{csv}/{t}.tbl"], stdout=subprocess.DEVNULL)
    con = duckdb.connect(f"{ds}/pumps.duckdb", read_only=True)
    sch = {}
    for t, c, d in con.execute("select table_name, column_name, data_type from information_schema.columns where table_schema='main' "
                               "order by table_name, ordinal_position").fetchall(): sch.setdefault(t, []).append((c, d))
    con.close()
    def script(target):
        L = ["import duckdb, time", f"con = duckdb.connect({target!r})", f"con.execute('SET threads={a.threads}')"]
        for t in TABLES:
            coldef = "{" + ", ".join(f"'{c}': '{d}'" for c, d in sch[t]) + "}"
            src = f"read_csv('{csv}/{t}.tbl', delim='|', header=false, quote='', escape='', auto_detect=false, columns={coldef})"
            L.append(f"con.execute({f'CREATE TABLE {t} AS SELECT * FROM {src}'!r})")
        L += ["con.execute('CHECKPOINT')" if target != ":memory:" else "pass", "con.close()"]
        return "\n".join(L)
    res = {"dataset": a.dataset, "threads": a.threads, "runs": {}}
    for where in ("hdd", "tmpfs"):
        root = f"{X}/stores" if where == "hdd" else "/dev/shm/agentdb_b3"; os.makedirs(root, exist_ok=True)
        for rep in range(a.reps):
            for s in ("agent", "duck_file", "duck_mem"):
                if where == "tmpfs" and s == "duck_mem": continue
                out = f"{root}/b3_{s}_{a.dataset}" + (".duckdb" if s == "duck_file" else "")
                for f in (out, out + ".wal"):
                    if os.path.isdir(f): shutil.rmtree(f)
                    elif os.path.exists(f): os.remove(f)
                subprocess.run(["sync"]); t0 = time.perf_counter()
                if s == "agent": p = subprocess.run([f"{B}/e1_agent/load", csv, out, str(a.threads)], capture_output=True)
                else: p = subprocess.run([sys.executable, "-c", script(out if s == "duck_file" else ":memory:")], capture_output=True)
                dt = time.perf_counter() - t0
                size = sum(os.path.getsize(f) for f in files(out)) if os.path.exists(out) else None
                flush = None
                if s == "agent" and where == "hdd":
                    t1 = time.perf_counter()
                    for f in files(out):
                        fd = os.open(f, os.O_RDONLY); os.fsync(fd); os.close(fd)
                    flush = time.perf_counter() - t1
                r = res["runs"].setdefault(f"{s}_{where}", {"wall_s": [], "flush_s": [], "bytes": [], "exit": []})
                r["wall_s"].append(round(dt, 3)); r["exit"].append(p.returncode); r["bytes"].append(size)
                if flush is not None: r["flush_s"].append(round(flush, 3))
                print(where, rep, s, round(dt, 3), size, flush and round(flush, 3), p.returncode, flush=True)
                for f in (out, out + ".wal"):
                    if os.path.isdir(f): shutil.rmtree(f)
                    elif os.path.exists(f): os.remove(f)
    shutil.rmtree("/dev/shm/agentdb_b3", ignore_errors=True)
    json.dump(res, open(a.out, "w"), indent=1)


ap = argparse.ArgumentParser(); ap.add_argument("mode"); ap.add_argument("--dataset", required=True)
ap.add_argument("--threads", type=int, default=32); ap.add_argument("--reps", type=int, default=5); ap.add_argument("--out", required=True)
a = ap.parse_args(); queries(a) if a.mode == "queries" else load(a)
