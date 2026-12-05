#!/usr/bin/env python3
"""E3: simulated power loss in --fsync mode (complements crash.py, where SIGKILL keeps everything the OS had).
   e3_powerloss.py --out results/e3_powerloss.json [--points 1,2,100,700,1284]
The engine runs under bench/powerloss.so, which ends the process right after the N-th fdatasync of the redo log and keeps,
in a shadow directory, only what was synced. From that we build three on-disk states per cut point N:
   lost      data files as they were after `load` (no in-place update survived) + the log as synced at commit N
   partial   the same, plus a random 30% of the 4 KB data pages the process had modified (background writeback)
   torn      data files after `load` + the log as synced at commit N-1 with the first half of commit N's log bytes
             (a record that was being written when the power failed)
Expected after recovery: exactly the reference state after the N-th (lost, partial) / (N-1)-th (torn) state-changing
transaction, and 1,000 further stream lines must then give the reference results."""
import argparse, hashlib, json, os, random, shutil, subprocess, sys, time

X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
E3 = f"{X}/e3_txn"; TXN = f"{E3}/agent/txn"; CSV = os.path.abspath(f"{X}/../pilot/data/sf1/csv")
ROOT = "/dev/shm/agentdb_pl"            # all states are simulated, so the medium does not matter; tmpfs keeps it fast
REF = f"{E3}/harness/cache/ref_sf1.db"; STREAM = f"{E3}/eval/sf1_1M_s2.txt"; EXPECTED = f"{E3}/eval/sf1_1M_s2.expected"
LINES = 3000


def sha(cmd):
    p = subprocess.Popen(cmd, stdout=subprocess.PIPE); h = hashlib.sha256()
    for c in iter(lambda: p.stdout.read(1 << 22), b""): h.update(c)
    return h.hexdigest(), p.wait()


_ref = {}
def ref_state(L):
    """sha256 of the reference dump after stream lines 1..L"""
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
    """run until the n-th log sync, return (live dir = everything the OS had, shadow dir = what was synced)"""
    live, shadow = f"{ROOT}/live_{tag}", f"{ROOT}/shadow_{tag}"
    copydir(base, live); copydir(base, shadow)
    env = dict(os.environ, LD_PRELOAD=f"{X}/bench/powerloss.so", POWERLOSS_AT=str(n), POWERLOSS_SHADOW=shadow)
    p = subprocess.run([TXN, "run", live, f"{ROOT}/stream.txt", "--fsync"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=env)
    return live, shadow, p.returncode


def check(state, L_expect, lines, exp):
    info = subprocess.run([TXN, "info", state], capture_output=True, text=True)
    try: L = int(info.stdout.split()[0])
    except (ValueError, IndexError): return {"ok": False, "why": f"info: {info.stdout!r} {info.stderr[-100:]!r}"}
    got, rc = sha([TXN, "dump", state])
    ok_state = rc == 0 and got == ref_state(L_expect)
    rest = f"{ROOT}/rest.txt"; open(rest, "w").writelines(lines[L_expect:L_expect + 1000])
    r = subprocess.run([TXN, "run", state, rest], capture_output=True, text=True)
    ok_cont = r.returncode == 0 and r.stdout.splitlines() == [x.rstrip("\n") for x in exp[L_expect:L_expect + 1000]]
    return {"ok": L == L_expect and ok_state and ok_cont, "L": L, "L_expected": L_expect, "state_equal": ok_state, "continues": ok_cont}


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--points", default="1,2,100,700,1284")
    a = ap.parse_args()
    shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
    lines = [next(f) for f in [open(STREAM)] for _ in range(LINES + 1000)]
    exp = [next(f) for f in [open(EXPECTED)] for _ in range(LINES + 1000)]
    open(f"{ROOT}/stream.txt", "w").writelines(lines[:LINES])
    wline = [i + 1 for i, r in enumerate(exp[:LINES]) if r.startswith(("NO|", "PAY|", "SHIP|", "DEL|"))]   # line of k-th write
    base = f"{ROOT}/base"
    subprocess.run([TXN, "load", CSV, base], stdout=subprocess.DEVNULL, check=True)      # the durable state after load
    rnd = random.Random(11); res = {"points": {}}
    for n in [int(x) for x in a.points.split(",")]:
        live, shadow, rc = cut(base, n, "n")
        R = res["points"][str(n)] = {"exit_at_cut": rc, "stream_line": wline[n - 1]}
        # lost: only synced content survives
        st = f"{ROOT}/state"; copydir(shadow, st); R["lost"] = check(st, wline[n - 1], lines, exp)
        # partial: some modified data pages survived as well
        copydir(shadow, st); changed = 0
        for f in os.listdir(live):
            if f == "wal" or not os.path.isfile(f"{live}/{f}") or not os.path.exists(f"{st}/{f}"): continue
            A = open(f"{live}/{f}", "rb").read()
            with open(f"{st}/{f}", "r+b") as o:
                B = o.read()
                for off in range(0, min(len(A), len(B)), 4096):
                    if A[off:off + 4096] != B[off:off + 4096] and rnd.random() < 0.3:
                        o.seek(off); o.write(A[off:off + 4096]); changed += 1
        R["partial"] = dict(check(st, wline[n - 1], lines, exp), pages_carried_over=changed)
        # torn: log as of commit n-1 plus the first half of commit n's bytes
        if n > 1: _, shadow_prev, _ = cut(base, n - 1, "p"); wal_prev = open(f"{shadow_prev}/wal", "rb").read()
        else: wal_prev = open(f"{base}/wal", "rb").read()
        wal_n = open(f"{shadow}/wal", "rb").read()
        diff = [i for i in range(min(len(wal_prev), len(wal_n))) if wal_prev[i] != wal_n[i]]
        torn = bytearray(wal_prev)
        for i in diff[:len(diff) // 2]: torn[i] = wal_n[i]
        copydir(base if n == 1 else shadow_prev, st); open(f"{st}/wal", "wb").write(bytes(torn))
        R["torn"] = dict(check(st, wline[n - 2] if n > 1 else 0, lines, exp), log_bytes_of_commit=len(diff))
        print(n, {k: (v["ok"] if isinstance(v, dict) else v) for k, v in R.items()}, flush=True)
        json.dump(res, open(a.out, "w"), indent=1)
    shutil.rmtree(ROOT, ignore_errors=True)
    allok = all(v[s]["ok"] for v in res["points"].values() for s in ("lost", "partial", "torn"))
    res["all_ok"] = allok; json.dump(res, open(a.out, "w"), indent=1); print("ALL OK" if allok else "FAILURES")


if __name__ == "__main__":
    main()
