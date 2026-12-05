#!/usr/bin/env python3
"""Crash test for an E3 implementation (semantics in ../TXN_SPEC.md).
   crash.py <agent_dir> <csv_dir> <stream> <ref_db> <kill_after_ms> <work_dir> [--fsync] [--rest N]

 1. `txn load` a fresh db, start `txn run db stream`, SIGKILL it after <kill_after_ms> ms.
 2. `txn info db` -> L.  Checks: every result line printed before the kill equals the reference;
    L >= the last printed state-changing transaction; `txn dump db` == reference state after stream lines 1..L.
 3. Recovery leaves a usable db: `txn run` on stream lines L+1 .. L+N (default 20000) must give the reference results
    and the reference final state.
<ref_db> is a SQLite file produced by `ref.py load` from the same <csv_dir>; it is copied, never modified."""
import hashlib, os, shutil, signal, subprocess, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
WRITE_OK = ("NO|", "PAY|", "SHIP|", "DEL|")


def sha(cmd):
    p = subprocess.Popen(cmd, stdout=subprocess.PIPE)
    h = hashlib.sha256()
    for chunk in iter(lambda: p.stdout.read(1 << 22), b""): h.update(chunk)
    rc = p.wait()
    return h.hexdigest(), rc


def ref_run(ref_db, work, stream, max_lines, tag):
    db = f"{work}/ref_{tag}.db"
    for ext in ("", "-wal", "-shm"):
        if os.path.exists(db + ext): os.remove(db + ext)
    shutil.copyfile(ref_db, db)
    res = subprocess.run([sys.executable, f"{HERE}/ref.py", "run", db, stream, str(max_lines)],
                         capture_output=True, text=True, check=True).stdout.splitlines()
    return db, res


def main():
    import argparse
    ap = argparse.ArgumentParser()
    for a in ("agent", "csv_dir", "stream", "ref_db", "kill_ms", "work"): ap.add_argument(a)
    ap.add_argument("--fsync", action="store_true"); ap.add_argument("--rest", type=int, default=20000)
    a = ap.parse_args()
    agent, csv_dir, stream, ref_db, kill_ms, work, fsync, rest = (a.agent, a.csv_dir, a.stream, a.ref_db, a.kill_ms,
                                                                   a.work, a.fsync, a.rest)
    agent, work, stream = os.path.abspath(agent), os.path.abspath(work), os.path.abspath(stream)
    txn = f"{agent}/txn"
    os.makedirs(work, exist_ok=True)
    db = f"{work}/db"
    shutil.rmtree(db, ignore_errors=True)
    subprocess.run([txn, "load", csv_dir, db], check=True, stdout=subprocess.DEVNULL)
    lines = open(stream, encoding="utf-8").read().splitlines()

    # 1. run and kill
    out_path = f"{work}/out.txt"
    with open(out_path, "wb") as out:
        cmd = [txn, "run", db, stream] + (["--fsync"] if fsync else [])
        t0 = time.perf_counter()
        p = subprocess.Popen(cmd, stdout=out, stderr=subprocess.DEVNULL)
        while time.perf_counter() - t0 < int(kill_ms) / 1000 and p.poll() is None:
            time.sleep(0.001)
        killed = p.poll() is None
        if killed: p.send_signal(signal.SIGKILL)
        p.wait()
    raw = open(out_path, "rb").read().decode("utf-8", "replace")
    printed = raw.split("\n")[:-1]                     # complete lines only
    m = len(printed)

    # 2. recovery checks
    info = subprocess.run([txn, "info", db], capture_output=True, text=True)
    try:
        L = int(info.stdout.strip().split()[0])
    except (ValueError, IndexError):
        print(f"FAIL info printed {info.stdout!r} (exit {info.returncode})"); sys.exit(1)
    errors = []
    if not 0 <= L <= len(lines): errors.append(f"L={L} outside 0..{len(lines)}")
    upto = min(max(m, L) + rest, len(lines))
    _, ref_all = ref_run(ref_db, work, stream, upto, "all")
    for i in range(m):
        if printed[i] != ref_all[i]:
            errors.append(f"printed line {i + 1} = {printed[i]!r}, reference {ref_all[i]!r}"); break
    last_ack = max([i + 1 for i in range(m) if ref_all[i].startswith(WRITE_OK)], default=0)
    if L < last_ack: errors.append(f"L={L} but transaction on line {last_ack} was acknowledged (lost committed work)")
    ref_db_L, _ = ref_run(ref_db, work, stream, L, "L")
    want, _ = sha([sys.executable, f"{HERE}/ref.py", "dump", ref_db_L])
    got, rc = sha([txn, "dump", db])
    if want != got or rc != 0: errors.append(f"dump after recovery differs from reference state after line {L} (dump exit {rc})")

    # 3. continue from the recovered state
    rest_path = f"{work}/rest.txt"
    open(rest_path, "w", encoding="utf-8").write("".join(l + "\n" for l in lines[L:upto]))
    r = subprocess.run([txn, "run", db, rest_path], capture_output=True, text=True)
    got_rest = r.stdout.splitlines()
    if r.returncode != 0 or got_rest != ref_all[L:upto]:
        k = next((i for i, (a, b) in enumerate(zip(got_rest, ref_all[L:upto])) if a != b), min(len(got_rest), upto - L))
        errors.append(f"continuing after recovery: exit {r.returncode}, first difference at stream line {L + k + 1}: "
                      f"{(got_rest[k] if k < len(got_rest) else None)!r} vs {(ref_all[L + k] if L + k < upto else None)!r}")
    else:
        ref_db_all = f"{work}/ref_all.db"
        want2, _ = sha([sys.executable, f"{HERE}/ref.py", "dump", ref_db_all])
        got2, rc2 = sha([txn, "dump", db])
        if want2 != got2 or rc2 != 0: errors.append("final state after continuing differs from reference")

    status = "OK" if not errors else "FAIL"
    print(f"{status} kill_after={kill_ms}ms killed={killed} printed={m} last_acked_write={last_ack} L={L} "
          f"continued={upto - L}" + ("" if not errors else "  " + " | ".join(errors)))
    sys.exit(0 if not errors else 1)


if __name__ == "__main__":
    main()
