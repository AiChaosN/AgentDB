#!/usr/bin/env python3
"""E3: randomized power-loss states (extends e3_powerloss.py, which tests three hand-picked states per cut point).
   e3_powerloss2.py --out results/e3_powerloss2.json [--points 1,2,3,10,...] [--trials 16] [--seed 7]
The engine runs with --fsync under bench/powerloss.so until the N-th log sync returns. `live` is everything the OS held at
that moment, `shadow(N)` what had been synced. A crash state is then drawn at random:
   data files:  the durable state after `load`, plus a random subset of the 4 KB pages the process had modified
                (writeback may have flushed any of them: fraction 0, 0.1, 0.5, 0.9 or 1 of the modified pages);
   log:         the log as synced at commit N-1, plus a random subset of the 512-byte sectors in which the synced log of
                commit N differs from it (sector order is arbitrary, so the commit word may arrive without its record).
The N-th transaction was being committed, so a correct engine recovers to exactly the reference state after N-1 or after N
state-changing transactions, reports which, and continues from there giving the reference results.
Pass = (L in {L(N-1), L(N)}) and dump == reference dump at L and the next 1,000 stream lines give the reference output."""
import argparse, hashlib, json, os, random, shutil, subprocess, sys, time

X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
E3 = f"{X}/e3_txn"; TXN = f"{E3}/agent/txn"; CSV = os.path.abspath(f"{X}/../pilot/data/sf1/csv")
ROOT = "/dev/shm/agentdb_pl2"
REF = f"{E3}/harness/cache/ref_sf1.db"; STREAM = f"{E3}/eval/sf1_1M_s2.txt"; EXPECTED = f"{E3}/eval/sf1_1M_s2.expected"
LINES = 3000


def sha(cmd):
    p = subprocess.Popen(cmd, stdout=subprocess.PIPE); h = hashlib.sha256()
    for c in iter(lambda: p.stdout.read(1 << 22), b""): h.update(c)
    return h.hexdigest(), p.wait()


_ref = {}
def ref_state(L):
    if L not in _ref:
        db = f"{ROOT}/ref.db"
        for e in ("", "-wal", "-shm"):
            if os.path.exists(db + e): os.remove(db + e)
        shutil.copyfile(REF, db)
        subprocess.run([sys.executable, f"{E3}/harness/ref.py", "run", db, STREAM, str(L)], stdout=subprocess.DEVNULL, check=True)
        _ref[L] = sha([sys.executable, f"{E3}/harness/ref.py", "dump", db])[0]
    return _ref[L]


def copydir(a, b):
    shutil.rmtree(b, ignore_errors=True); shutil.copytree(a, b)


def cut(base, n, tag):
    live, shadow = f"{ROOT}/live_{tag}", f"{ROOT}/shadow_{tag}"
    copydir(base, live); copydir(base, shadow)
    env = dict(os.environ, LD_PRELOAD=f"{X}/bench/powerloss.so", POWERLOSS_AT=str(n), POWERLOSS_SHADOW=shadow)
    p = subprocess.run([TXN, "run", live, f"{ROOT}/stream.txt", "--fsync"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=env)
    return live, shadow, p.returncode


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True)
    ap.add_argument("--points", default="1,2,3,10,50,100,300,500,700,900,1100,1284"); ap.add_argument("--trials", type=int, default=16)
    ap.add_argument("--seed", type=int, default=7)
    a = ap.parse_args()
    shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
    lines = [next(f) for f in [open(STREAM)] for _ in range(LINES + 1000)]
    exp = [next(f) for f in [open(EXPECTED)] for _ in range(LINES + 1000)]
    open(f"{ROOT}/stream.txt", "w").writelines(lines[:LINES])
    wline = [i + 1 for i, r in enumerate(exp[:LINES]) if r.startswith(("NO|", "PAY|", "SHIP|", "DEL|"))]
    base = f"{ROOT}/base"
    subprocess.run([TXN, "load", CSV, base], stdout=subprocess.DEVNULL, check=True)
    rnd = random.Random(a.seed); res = {"seed": a.seed, "trials_per_point": a.trials, "points": {}, "trials": 0, "passed": 0}
    t0 = time.time()
    for n in [int(x) for x in a.points.split(",")]:
        live, shadow, rc = cut(base, n, "n")
        wal_n = open(f"{shadow}/wal", "rb").read()
        if n > 1: _, shadow_prev, _ = cut(base, n - 1, "p"); wal_prev = open(f"{shadow_prev}/wal", "rb").read()
        else: wal_prev = open(f"{base}/wal", "rb").read()
        m = min(len(wal_prev), len(wal_n))
        sectors = [o for o in range(0, m, 512) if wal_prev[o:o + 512] != wal_n[o:o + 512]]
        # modified data pages (live vs the durable state after load)
        mod = {}
        for f in sorted(os.listdir(live)):
            if f == "wal" or not os.path.isfile(f"{live}/{f}") or not os.path.exists(f"{base}/{f}"): continue
            A, B = open(f"{live}/{f}", "rb").read(), open(f"{base}/{f}", "rb").read()
            pages = [o for o in range(0, min(len(A), len(B)), 4096) if A[o:o + 4096] != B[o:o + 4096]]
            if pages or len(A) != len(B): mod[f] = (A, pages, len(B))
        L_prev, L_n = (wline[n - 2] if n > 1 else 0), wline[n - 1]
        P = res["points"][str(n)] = {"exit_at_cut": rc, "log_sectors_of_commit": len(sectors),
                                     "modified_data_pages": sum(len(v[1]) for v in mod.values()), "L_prev": L_prev, "L_n": L_n, "trials": []}
        for k in range(a.trials):
            frac = [0.0, 0.1, 0.5, 0.9, 1.0][k % 5]
            # log sectors: none / all / first half / only the last / random subset
            mode = ["random", "none", "all", "last_only", "all_but_first", "random", "random", "random"][k % 8]
            if mode == "none": keep = []
            elif mode == "all": keep = list(sectors)
            elif mode == "last_only": keep = sectors[-1:]
            elif mode == "all_but_first": keep = sectors[1:]
            else: keep = [s for s in sectors if rnd.random() < 0.5]
            st = f"{ROOT}/state"; copydir(base, st)
            carried = 0
            for f, (A, pages, blen) in mod.items():
                with open(f"{st}/{f}", "r+b") as o:
                    if len(A) > blen and rnd.random() < frac:          # the file had grown and the growth reached the disk
                        o.seek(blen); o.write(A[blen:])
                    for off in pages:
                        if rnd.random() < frac: o.seek(off); o.write(A[off:off + 4096]); carried += 1
            w = bytearray(wal_prev)
            for s in keep: w[s:s + 512] = wal_n[s:s + 512]
            open(f"{st}/wal", "wb").write(bytes(w))
            info = subprocess.run([TXN, "info", st], capture_output=True, text=True)
            T = {"data_fraction": frac, "data_pages": carried, "log_mode": mode, "log_sectors": len(keep)}
            try: L = int(info.stdout.split()[0])
            except (ValueError, IndexError): L = None; T["why"] = f"info: {info.stdout[:80]!r} {info.stderr[-120:]!r}"
            T["L"] = L
            if L in (L_prev, L_n):
                got, drc = sha([TXN, "dump", st])
                T["state_equal"] = drc == 0 and got == ref_state(L)
                rest = f"{ROOT}/rest.txt"; open(rest, "w").writelines(lines[L:L + 1000])
                r = subprocess.run([TXN, "run", st, rest], capture_output=True, text=True)
                T["continues"] = r.returncode == 0 and r.stdout.splitlines() == [x.rstrip("\n") for x in exp[L:L + 1000]]
                T["recovered_to"] = "N" if L == L_n and L_n != L_prev else "N-1"
            T["ok"] = bool(L in (L_prev, L_n) and T.get("state_equal") and T.get("continues"))
            P["trials"].append(T); res["trials"] += 1; res["passed"] += T["ok"]
        print(n, f"sectors={len(sectors)} pages={P['modified_data_pages']}", "pass", sum(t["ok"] for t in P["trials"]), "/", a.trials,
              "to N:", sum(t.get("recovered_to") == "N" for t in P["trials"]), f"{time.time() - t0:.0f}s", flush=True)
        json.dump(res, open(a.out, "w"), indent=1)
    shutil.rmtree(ROOT, ignore_errors=True)
    res["all_ok"] = res["passed"] == res["trials"]; json.dump(res, open(a.out, "w"), indent=1)
    print("ALL OK" if res["all_ok"] else "FAILURES", res["passed"], "/", res["trials"])


if __name__ == "__main__":
    main()
