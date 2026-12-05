#!/usr/bin/env python3
"""Independent acceptance of maint/agent/apply on batches the agent has not seen.   validate.py [--sf10]
SF1: a normal and an extreme batch with new seeds, plus insert-only, delete-only and empty variants of the normal one.
--sf10: one 0.1% batch on the real SF10 store (store copied to tmpfs; apply timed 3 times), checked against a fresh load."""
import json, os, shutil, statistics as st, subprocess, sys, time
X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
P = os.path.abspath(f"{X}/../pilot/data"); M = f"{X}/maint"; APPLY = f"{M}/agent/apply"
TABLES = ["region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem"]
res = {}

def check(store, after_csv):
    p = subprocess.run([sys.executable, f"{M}/check_apply.py", store, after_csv], capture_output=True, text=True)
    return p.stdout.strip().split("\n")[0]

def run_case(name, base_store, batch, after_csv, work, threads=32, reps=1):
    ts = []
    for r in range(reps):
        shutil.rmtree(work, ignore_errors=True); shutil.copytree(base_store, work); subprocess.run(["sync"])
        t0 = time.perf_counter(); p = subprocess.run([APPLY, work, batch, str(threads)], capture_output=True, text=True); ts.append(time.perf_counter() - t0)
        if p.returncode != 0: res[name] = {"verdict": f"apply exit {p.returncode}: {p.stderr[-200:]}"}; print(name, res[name]); return
    v = check(work, after_csv)
    res[name] = {"verdict": v, "apply_s": [round(t, 3) for t in ts], "median_s": round(st.median(ts), 3)}
    print(name, res[name], flush=True); shutil.rmtree(work, ignore_errors=True)

def variant(src, dst, keep_ins, keep_del, base_csv):
    """derive insert-only / delete-only / empty batches and their 'after' data from a full batch"""
    shutil.rmtree(dst, ignore_errors=True); os.makedirs(f"{dst}/batch"); os.makedirs(f"{dst}/after/csv")
    for f in ("orders.ins.tbl", "lineitem.ins.tbl"):
        if keep_ins: shutil.copyfile(f"{src}/batch/{f}", f"{dst}/batch/{f}")
        else: open(f"{dst}/batch/{f}", "w").close()
    if keep_del: shutil.copyfile(f"{src}/batch/orders.del.keys", f"{dst}/batch/orders.del.keys")
    else: open(f"{dst}/batch/orders.del.keys", "w").close()
    dele = set(open(f"{dst}/batch/orders.del.keys").read().split())
    for t in TABLES:
        if t not in ("orders", "lineitem"): os.symlink(f"{base_csv}/{t}.tbl", f"{dst}/after/csv/{t}.tbl"); continue
        with open(f"{dst}/after/csv/{t}.tbl", "wb") as o:
            with open(f"{base_csv}/{t}.tbl", "rb") as f:
                for ln in f:
                    if not dele or ln.split(b"|", 1)[0].decode() not in dele: o.write(ln)
            o.write(open(f"{dst}/batch/{t}.ins.tbl", "rb").read())

if "--sf10" not in sys.argv:
    d = f"{M}/data"
    subprocess.run([sys.executable, f"{M}/make_batch.py", f"{P}/sf1", "0.001", "101", f"{d}/val_n"], check=True, stdout=subprocess.DEVNULL)
    subprocess.run([sys.executable, f"{M}/make_batch.py", f"{P}/sf1", "0.002", "102", f"{d}/val_x", "--extreme"], check=True, stdout=subprocess.DEVNULL)
    variant(f"{d}/val_n", f"{d}/val_ins", True, False, f"{P}/sf1/csv"); variant(f"{d}/val_n", f"{d}/val_del", False, True, f"{P}/sf1/csv")
    variant(f"{d}/val_n", f"{d}/val_empty", False, False, f"{P}/sf1/csv")
    for name in ("val_n", "val_x", "val_ins", "val_del", "val_empty"):
        run_case(f"sf1 {name}", f"{X}/stores/agent_sf1", f"{d}/{name}/batch", f"{d}/{name}/after/csv", f"{d}/work_store")
    # two batches in sequence: extreme batch, then a normal one on top of the result
    for t in (1, 32):
        run_case(f"sf1 val_n threads={t}", f"{X}/stores/agent_sf1", f"{d}/val_n/batch", f"{d}/val_n/after/csv", f"{d}/work_store", threads=t)
    json.dump(res, open(f"{X}/results/maint_sf1.json", "w"), indent=1)
else:
    d = f"{M}/data"; shm = "/dev/shm/agentdb_maint"; os.makedirs(shm, exist_ok=True)
    if not os.path.isdir(f"{d}/val_sf10/batch"):
        subprocess.run([sys.executable, f"{M}/make_batch.py", f"{P}/sf10", "0.001", "303", f"{d}/val_sf10"], check=True)
    for t in TABLES: subprocess.run(["cat", f"{d}/val_sf10/after/csv/{t}.tbl"], stdout=subprocess.DEVNULL)
    run_case("sf10 0.1% tmpfs", f"{X}/stores/agent_sf10", f"{d}/val_sf10/batch", f"{d}/val_sf10/after/csv", f"{shm}/store", reps=3)
    shutil.rmtree(shm, ignore_errors=True)
    json.dump(res, open(f"{X}/results/maint_sf10.json", "w"), indent=1)
