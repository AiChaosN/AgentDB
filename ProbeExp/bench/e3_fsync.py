#!/usr/bin/env python3
"""E3 follow-up: what does a commit cost when every commit must reach the disk, and why?   e3_fsync.py --out results/e3_fsync.json
Runs the first N lines of the unseen SF1 stream with fsync per commit, 3 times each, interleaved:
   agent          ./txn run --fsync            (64 MB redo ring: no checkpoint within N lines)
   sqlite_ckpt1000  SQLite FULL, default wal_autocheckpoint=1000 pages (the configuration measured before)
   sqlite_ckpt16k   SQLite FULL, wal_autocheckpoint=16384 pages = a 64 MB log, like the agent's ring
   sqlite_nockpt    SQLite FULL, wal_autocheckpoint=0 (never checkpoints during the run)
Reports wall time, write commits per second, and blocks written by the process (ru_oublock, 512-byte units)."""
import argparse, json, os, resource, shutil, statistics as st, subprocess, sys, time
X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
E3 = f"{X}/e3_txn"; W = f"{X}/stores/e3_work"; CSV = os.path.abspath(f"{X}/../pilot/data/sf1/csv")
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--lines", type=int, default=2000)
ap.add_argument("--reps", type=int, default=3)
ap.add_argument("--work", default=W, help="directory on the device to test (default: the project disk)")
a = ap.parse_args(); W = os.path.abspath(a.work)
os.makedirs(W, exist_ok=True)
stream, exp = f"{W}/fs_prefix.txt", f"{W}/fs_prefix.expected"
with open(f"{E3}/eval/sf1_1M_s2.txt") as f, open(stream, "w") as o: o.writelines(f.readline() for _ in range(a.lines))
with open(f"{E3}/eval/sf1_1M_s2.expected") as f, open(exp, "w") as o: o.writelines(f.readline() for _ in range(a.lines))
writes = sum(1 for ln in open(exp) if ln.startswith(("NO|", "PAY|", "SHIP|", "DEL|")))
pristine = f"{W}/sqlite_pristine.db"
if not os.path.exists(pristine): subprocess.run([f"{E3}/baseline/sqlite_txn", "load", CSV, pristine], check=True)

def child(cmd, out, env=None):
    subprocess.run(["sync"])
    r0 = resource.getrusage(resource.RUSAGE_CHILDREN); t0 = time.perf_counter()
    with open(out, "wb") as o: rc = subprocess.run(cmd, stdout=o, stderr=subprocess.DEVNULL, env=env).returncode
    dt = time.perf_counter() - t0; r1 = resource.getrusage(resource.RUSAGE_CHILDREN)
    ok = rc == 0 and subprocess.run(["cmp", "-s", out, exp]).returncode == 0
    return dt, r1.ru_oublock - r0.ru_oublock, ok

res = {"lines": a.lines, "write_commits": writes, "work_dir": W, "runs": {}}
cfg = {"agent": None, "sqlite_ckpt1000": "PRAGMA wal_autocheckpoint=1000", "sqlite_ckpt16k": "PRAGMA wal_autocheckpoint=16384",
       "sqlite_nockpt": "PRAGMA wal_autocheckpoint=0"}
for rep in range(a.reps):
    for name, pragma in cfg.items():
        if name == "agent":
            db = f"{W}/agent_fs"; shutil.rmtree(db, ignore_errors=True)
            subprocess.run([f"{E3}/agent/txn", "load", CSV, db], stdout=subprocess.DEVNULL, check=True)
            dt, blocks, ok = child([f"{E3}/agent/txn", "run", db, stream, "--fsync"], f"{W}/fs.out")
        else:
            db = f"{W}/sqlite_fs.db"
            for f in (db, db + "-wal", db + "-shm"):
                if os.path.exists(f): os.remove(f)
            shutil.copyfile(pristine, db)
            dt, blocks, ok = child([f"{E3}/baseline/sqlite_txn", "run", db, stream, "--fsync"], f"{W}/fs.out",
                                   env=dict(os.environ, SQLITE_EXTRA_PRAGMA=pragma))
        r = res["runs"].setdefault(name, {"s": [], "oublock": [], "ok": []})
        r["s"].append(round(dt, 3)); r["oublock"].append(blocks); r["ok"].append(ok)
        print(rep, name, round(dt, 2), "s", round(writes / dt), "write commits/s", round(blocks * 512 / writes), "bytes written per commit", ok, flush=True)
for name, r in res["runs"].items():
    r["commits_per_s"] = round(writes / st.median(r["s"]), 1); r["bytes_per_commit"] = round(st.median(r["oublock"]) * 512 / writes)
json.dump(res, open(a.out, "w"), indent=1)
print({k: (v["commits_per_s"], v["bytes_per_commit"]) for k, v in res["runs"].items()})
