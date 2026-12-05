#!/usr/bin/env python3
"""E1: time getting the raw .tbl files of one dataset into each system, and measure the size of the result.
   e1_bench.py --dataset sf10 --threads 32 --reps 3 --out results/e1_sf10_t32.json [--systems ...] [--keep]
Systems (all whole processes, warm page cache for the input):
   duck_file      DuckDB: CREATE TABLE t AS SELECT * FROM read_csv(...) for the 8 tables into a new .duckdb file
   duck_mem       the same into an in-memory DuckDB database (nothing written: a lower bound for DuckDB)
   parquet_zstd   DuckDB: COPY (SELECT * FROM read_csv(...)) TO t.parquet (zstd), one file per table
   parquet_snappy the same with snappy
   agent          the E1 agent's ./load <csv_dir> <store_dir> <threads>
For every system that writes files without fsync (agent, parquet_*), the time to fsync its output afterwards is
reported separately as flush_s (DuckDB fsyncs its database file itself at checkpoint).
With --keep the last repetition's outputs stay in ProbeExp/stores/ (used by E2)."""
import argparse, glob, json, os, shutil, statistics, subprocess, sys, time

X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
PILOT = os.path.join(X, "..", "pilot")
AGENT = os.path.join(X, "e1_ingest", "agent")
TABLES = ["region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem"]


def schema(ds):
    import duckdb
    con = duckdb.connect(f"{PILOT}/data/{ds}/tpch.duckdb", read_only=True)
    s = {}
    for t, c, d in con.execute("select table_name, column_name, data_type from information_schema.columns "
                               "where table_schema='main' order by table_name, ordinal_position").fetchall():
        s.setdefault(t, []).append((c, d))
    con.close()
    return s


def src(csv, t, cols):
    coldef = "{" + ", ".join(f"'{c}': '{d}'" for c, d in cols) + "}"
    return (f"read_csv('{csv}/{t}.tbl', delim='|', header=false, quote='', escape='', auto_detect=false, columns={coldef})")


def duck_script(kind, csv, out, threads, sch):
    target = out if kind == "duck_file" else ":memory:"
    lines = ["import duckdb, time", f"con = duckdb.connect({target!r})", f"con.execute('SET threads={threads}')",
             "t0 = time.perf_counter()"]
    for t in TABLES:
        s = src(csv, t, sch[t])
        if kind in ("duck_file", "duck_mem"):
            lines.append(f"con.execute({f'CREATE TABLE {t} AS SELECT * FROM {s}'!r})")
        else:
            comp = kind.split("_")[1]
            lines.append(f"con.execute({f'COPY (SELECT * FROM {s}) TO ' + repr(out + '/' + t + '.parquet') + f' (FORMAT parquet, COMPRESSION {comp})'!r})")
    if kind == "duck_file":
        lines.append("con.execute('CHECKPOINT')")
    lines += ["con.close()", "print(time.perf_counter() - t0)"]
    return "\n".join(lines)


def size(path):
    if os.path.isfile(path): return os.path.getsize(path)
    return sum(os.path.getsize(f) for f in glob.glob(f"{path}/**", recursive=True) if os.path.isfile(f))


def fsync_all(path):
    t0 = time.perf_counter()
    files = [path] if os.path.isfile(path) else [f for f in glob.glob(f"{path}/**", recursive=True) if os.path.isfile(f)]
    for f in files:
        fd = os.open(f, os.O_RDONLY); os.fsync(fd); os.close(fd)
    return time.perf_counter() - t0


def drop_cache(paths):
    for f in paths:
        if os.path.isfile(f):
            fd = os.open(f, os.O_RDONLY); os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED); os.close(fd)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", required=True); ap.add_argument("--threads", type=int, default=32)
    ap.add_argument("--reps", type=int, default=3); ap.add_argument("--out", required=True)
    ap.add_argument("--systems", default="agent,duck_file,duck_mem,parquet_zstd,parquet_snappy")
    ap.add_argument("--keep", action="store_true")
    a = ap.parse_args()
    ds, systems = a.dataset, a.systems.split(",")
    csv = os.path.realpath(f"{PILOT}/data/{ds}/csv")
    sch = schema(ds if ds in ("sf1", "sf3", "sf10") else "sf1")
    stores = f"{X}/stores"; os.makedirs(stores, exist_ok=True)
    inputs = [f"{csv}/{t}.tbl" for t in TABLES]
    # keep the page cache for our input: drop other datasets and old outputs, then pre-warm
    others = [f for f in glob.glob(f"{PILOT}/data/*/*/*") + glob.glob(f"{PILOT}/data/*/tpch.duckdb")
              if os.path.realpath(f) not in set(inputs)]
    drop_cache(others)
    for f in inputs: subprocess.run(["cat", f], stdout=subprocess.DEVNULL)
    res = {"dataset": ds, "threads": a.threads, "reps": a.reps, "started": time.strftime("%F %T"),
           "loadavg_start": os.getloadavg(), "input_bytes": sum(os.path.getsize(f) for f in inputs), "runs": {}}
    outs = {"agent": f"{stores}/agent_{ds}", "duck_file": f"{stores}/duck_{ds}.duckdb", "duck_mem": ":memory:",
            "parquet_zstd": f"{stores}/parquet_zstd_{ds}", "parquet_snappy": f"{stores}/parquet_snappy_{ds}"}

    def clean(p):
        if p == ":memory:": return
        for q in (p, p + ".wal"):
            if os.path.isdir(q): shutil.rmtree(q)
            elif os.path.exists(q): os.remove(q)

    for rep in range(a.reps):
        for s in systems:
            out = outs[s]; clean(out)
            if s.startswith("parquet"): os.makedirs(out)
            r = res["runs"].setdefault(s, {"wall_s": [], "inproc_s": [], "flush_s": [], "bytes": [], "exit": []})
            subprocess.run(["sync"])      # no system starts with someone else's dirty pages (HDD writeback throttling)
            t0 = time.perf_counter()
            if s == "agent":
                p = subprocess.run([f"{AGENT}/load", csv, out, str(a.threads)], capture_output=True, text=True)
                inproc = None
            else:
                p = subprocess.run([sys.executable, "-c", duck_script(s, csv, out, a.threads, sch)], capture_output=True, text=True)
                inproc = float(p.stdout.strip().split()[-1]) if p.returncode == 0 else None
            wall = time.perf_counter() - t0
            r["wall_s"].append(round(wall, 3)); r["inproc_s"].append(inproc and round(inproc, 3)); r["exit"].append(p.returncode)
            if p.returncode != 0: r["stderr"] = (p.stderr or "")[-500:]
            if out != ":memory:" and p.returncode == 0:
                r["bytes"].append(size(out))
                r["flush_s"].append(round(fsync_all(out), 3) if s in ("agent",) or s.startswith("parquet") else 0.0)
            last = rep == a.reps - 1
            if not (a.keep and last): clean(out)
            print(f"rep {rep} {s:15s} wall={wall:7.2f}s  inproc={inproc}  bytes={r['bytes'][-1] if r['bytes'] else None}  "
                  f"flush={r['flush_s'][-1] if r['flush_s'] else None}  exit={p.returncode}", flush=True)
    for s, r in res["runs"].items():
        r["wall_median_s"] = statistics.median(r["wall_s"])
    res["loadavg_end"] = os.getloadavg()
    json.dump(res, open(a.out, "w"), indent=1)


if __name__ == "__main__":
    main()
