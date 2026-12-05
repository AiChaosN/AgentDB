#!/usr/bin/env python3
"""E3: correctness on unseen streams and initial data, then throughput of the agent's ./txn vs SQLite (C API) and DuckDB.
   e3_bench.py --out results/e3.json [--reps 5] [--skip-correctness] [--skip-duckdb]
Work directories go to ProbeExp/stores/e3_work (disk; the agent and SQLite write there without fsync in default mode)."""
import argparse, hashlib, json, os, shutil, statistics, subprocess, sys, time

X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
D = os.path.abspath(f"{X}/../pilot/data")
E3 = f"{X}/e3_txn"
TXN = f"{E3}/agent/txn"
SQ = f"{E3}/baseline/sqlite_txn"
WORK = f"{X}/stores/e3_work"
EVAL = {  # name -> (initial csv dir, stream)
    "sf1_1M_s2": (f"{D}/sf1/csv", f"{E3}/eval/sf1_1M_s2.txt"),
    "sf1shuf_200k_s3": (f"{D}/sf1_shuf/csv", f"{E3}/eval/sf1shuf_200k_s3.txt"),
    "sf3_300k_s4": (f"{D}/sf3/csv", f"{E3}/eval/sf3_300k_s4.txt"),
}


def sha_of(cmd):
    p = subprocess.Popen(cmd, stdout=subprocess.PIPE); h = hashlib.sha256()
    for c in iter(lambda: p.stdout.read(1 << 22), b""): h.update(c)
    return h.hexdigest(), p.wait()


def settle():
    """Flush machine-wide dirty pages before a timed run: on this HDD the kernel throttles writers while much dirty
    memory is outstanding, which would penalise whichever system runs after a large write (applies to every system)."""
    subprocess.run(["sync"])


def timed(cmd, out_path=None):
    settle()
    t0 = time.perf_counter()
    if out_path:
        with open(out_path, "wb") as o: p = subprocess.run(cmd, stdout=o, stderr=subprocess.PIPE)
    else:
        p = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    return time.perf_counter() - t0, p.returncode, p.stderr.decode(errors="replace")[-300:]


def size(path):
    if os.path.isfile(path): return os.path.getsize(path)
    return sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(path) for f in fs)


def rm(p):
    if os.path.isdir(p): shutil.rmtree(p)
    for q in (p, p + "-wal", p + "-shm"):
        if os.path.isfile(q): os.remove(q)


def same(a, b):
    return subprocess.run(["cmp", "-s", a, b]).returncode == 0


def head(src, n, dst):
    with open(src) as f, open(dst, "w") as o:
        for i, ln in enumerate(f):
            if i >= n: break
            o.write(ln)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True); ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--skip-correctness", action="store_true"); ap.add_argument("--skip-duckdb", action="store_true")
    ap.add_argument("--only-correctness", action="store_true")
    ap.add_argument("--fsync-lines", type=int, default=2000); ap.add_argument("--duckdb-lines", type=int, default=20000)
    a = ap.parse_args()
    os.makedirs(WORK, exist_ok=True)
    res = {"started": time.strftime("%F %T"), "loadavg_start": os.getloadavg(), "correctness": {}, "timing": {}}
    save = lambda: json.dump(res, open(a.out, "w"), indent=1)

    # 1. correctness of the agent on unseen data
    if not a.skip_correctness:
        for name, (csv, stream) in EVAL.items():
            db, out = f"{WORK}/agent_c", f"{WORK}/agent_c.out"
            rm(db)
            tl, rcl, errl = timed([TXN, "load", csv, db])
            tr, rcr, errr = timed([TXN, "run", db, stream], out)
            ok_res = rcr == 0 and same(out, f"{E3}/eval/{name}.expected")
            got, rcd = sha_of([TXN, "dump", db])
            want = open(f"{E3}/eval/{name}.dump.sha256").read().split()[0]
            res["correctness"][name] = {"load_exit": rcl, "run_exit": rcr, "results_equal": ok_res, "dump_equal": got == want,
                                        "load_s": round(tl, 3), "run_s": round(tr, 3), "stderr": (errl + errr)[-300:]}
            print("correctness", name, res["correctness"][name], flush=True); save()

    if a.only_correctness:
        res["finished"] = time.strftime("%F %T"); save(); return

    # 2. throughput on SF1, 1M transactions, default durability
    csv, stream = EVAL["sf1_1M_s2"]
    expected = f"{E3}/eval/sf1_1M_s2.expected"
    empty = f"{WORK}/empty.txt"; open(empty, "w").close()
    sq_pristine = f"{WORK}/sqlite_pristine.db"
    T = res["timing"]
    for k in ("agent_load", "agent_run", "agent_startup", "sqlite_load", "sqlite_off_run", "sqlite_normal_run"):
        T[k] = {"s": [], "ok": []}
    for rep in range(a.reps):
        # agent: load (E3a), start-up (run on empty stream), then the 1M stream on a fresh load
        db = f"{WORK}/agent_t"; rm(db)
        t, rc, _ = timed([TXN, "load", csv, db]); T["agent_load"]["s"].append(round(t, 4)); T["agent_load"]["ok"].append(rc == 0)
        if rep == 0: T["agent_db_bytes_after_load"] = size(db)
        t, rc, _ = timed([TXN, "run", db, empty]); T["agent_startup"]["s"].append(round(t, 4)); T["agent_startup"]["ok"].append(rc == 0)
        out = f"{WORK}/agent_t.out"
        t, rc, err = timed([TXN, "run", db, stream], out)
        T["agent_run"]["s"].append(round(t, 4)); T["agent_run"]["ok"].append(rc == 0 and same(out, expected))
        if rep == 0: T["agent_db_bytes_after_run"] = size(db)
        # sqlite: load (C API), then runs on fresh copies of the loaded file
        rm(sq_pristine)
        t, rc, _ = timed([SQ, "load", csv, sq_pristine]); T["sqlite_load"]["s"].append(round(t, 4)); T["sqlite_load"]["ok"].append(rc == 0)
        if rep == 0: T["sqlite_db_bytes_after_load"] = size(sq_pristine)
        for mode in ("off", "normal"):
            db = f"{WORK}/sqlite_t.db"; rm(db); shutil.copyfile(sq_pristine, db)
            subprocess.run(["cat", db], stdout=subprocess.DEVNULL)
            out = f"{WORK}/sqlite_t.out"
            t, rc, _ = timed([SQ, "run", db, stream, f"--{mode}"], out)
            T[f"sqlite_{mode}_run"]["s"].append(round(t, 4)); T[f"sqlite_{mode}_run"]["ok"].append(rc == 0 and same(out, expected))
        print("timing rep", rep, {k: v["s"][-1] for k, v in T.items() if isinstance(v, dict) and v.get("s")}, flush=True); save()

    # 3. strict durability: fsync at every commit, short prefix of the stream
    short = f"{WORK}/fsync_prefix.txt"; head(stream, a.fsync_lines, short)
    exp_short = f"{WORK}/fsync_prefix.expected"; head(expected, a.fsync_lines, exp_short)
    for k in ("agent_fsync_run", "sqlite_fsync_run"): T[k] = {"s": [], "ok": [], "lines": a.fsync_lines}
    for rep in range(3):
        db = f"{WORK}/agent_f"; rm(db); subprocess.run([TXN, "load", csv, db], stdout=subprocess.DEVNULL)
        out = f"{WORK}/agent_f.out"
        t, rc, _ = timed([TXN, "run", db, short, "--fsync"], out)
        T["agent_fsync_run"]["s"].append(round(t, 4)); T["agent_fsync_run"]["ok"].append(rc == 0 and same(out, exp_short))
        db = f"{WORK}/sqlite_f.db"; rm(db); shutil.copyfile(sq_pristine, db)
        out = f"{WORK}/sqlite_f.out"
        t, rc, _ = timed([SQ, "run", db, short, "--fsync"], out)
        T["sqlite_fsync_run"]["s"].append(round(t, 4)); T["sqlite_fsync_run"]["ok"].append(rc == 0 and same(out, exp_short))
        print("fsync rep", rep, T["agent_fsync_run"]["s"][-1], T["sqlite_fsync_run"]["s"][-1], flush=True); save()

    # 4. DuckDB (Python API), database on tmpfs, prefix of the stream
    if not a.skip_duckdb:
        shm = "/dev/shm/agentdb_e3"; os.makedirs(shm, exist_ok=True)
        dk = f"{shm}/bench.duckdb"; rm(dk); rm(dk + ".wal")
        t, rc, _ = timed([sys.executable, f"{E3}/baseline/duckdb_txn.py", "load", csv, dk])
        T["duckdb_load"] = {"s": [round(t, 4)], "ok": [rc == 0]}
        pre = f"{WORK}/duck_prefix.txt"; head(stream, a.duckdb_lines, pre)
        exp_pre = f"{WORK}/duck_prefix.expected"; head(expected, a.duckdb_lines, exp_pre)
        out = f"{WORK}/duck.out"
        t, rc, _ = timed([sys.executable, f"{E3}/baseline/duckdb_txn.py", "run", dk, pre], out)
        T["duckdb_run"] = {"s": [round(t, 4)], "ok": [rc == 0 and same(out, exp_pre)], "lines": a.duckdb_lines}
        rm(dk); rm(dk + ".wal")
        print("duckdb", T["duckdb_load"], T["duckdb_run"], flush=True)

    for k, v in T.items():
        if isinstance(v, dict) and v.get("s"): v["median_s"] = statistics.median(v["s"])
    res["loadavg_end"] = os.getloadavg(); res["finished"] = time.strftime("%F %T")
    save()


if __name__ == "__main__":
    main()
