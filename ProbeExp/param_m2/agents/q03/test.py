#!/usr/bin/env python3
# Correctness harness: compares ./q03 (and optionally other binaries) with the oracle for many parameter sets.
import sys, random, subprocess, datetime
P = "/path/to/AgentDB"
sys.path.insert(0, P + "/ProbeExp/param")
from check import compare
from oracle import expected
STORE = P + "/ProbeExp/stores/agent_sf1"; DATA = P + "/pilot/data/sf1"
bins = sys.argv[1].split(",") if len(sys.argv) > 1 else ["./q03"]
nrand = int(sys.argv[2]) if len(sys.argv) > 2 else 40
threads = [int(x) for x in sys.argv[3].split(",")] if len(sys.argv) > 3 else [1, 32]
segs = ["BUILDING", "AUTOMOBILE", "MACHINERY", "HOUSEHOLD", "FURNITURE"]
sets = [("BUILDING", "1995-03-15", "1995-03-15")]
ext = ["0001-01-01", "1970-01-01", "1991-12-31", "1992-01-01", "1992-01-02", "1992-01-03", "1995-06-17", "1998-08-02", "1998-08-03",
       "1998-12-01", "1998-12-02", "2000-02-29", "2059-09-18", "2100-01-01", "9999-12-31"]
for a in ext:
    for b in ext:
        sets.append((random.choice(segs), a, b))
sets += [("NOPE", "1995-03-15", "1995-03-15"), ("", "1998-12-31", "1992-01-01"), ("building", "1998-12-31", "1992-01-01"),
         ("BUILDING ", "1998-12-31", "1992-01-01"), ("BUILDIN", "1998-12-31", "1992-01-01"), ("BUILDINGS", "1998-12-31", "1992-01-01")]
for s in segs: sets.append((s, "1998-12-31", "1992-01-01"))
random.seed(7)
d0 = datetime.date(1991, 10, 1); span = (datetime.date(1999, 3, 1) - d0).days
for i in range(nrand):
    a = d0 + datetime.timedelta(days=random.randrange(span))
    if i % 3 == 0: b = a + datetime.timedelta(days=random.randint(-130, 130))
    else: b = d0 + datetime.timedelta(days=random.randrange(span))
    sets.append((random.choice(segs), a.isoformat(), b.isoformat()))
bad = 0; n = 0; nonempty = 0
for ps in sets:
    types, exp = expected("q03", DATA, list(ps))
    nonempty += bool(exp)
    for b in bins:
        for t in threads:
            r = subprocess.run([b, STORE, str(t), *ps], capture_output=True, text=True)
            act = [ln.split("|") for ln in r.stdout.split("\n") if ln != ""]
            v, why = compare(types, exp, act)
            n += 1
            if v != "EXACT" or r.returncode != 0 or r.stderr:
                bad += 1; print("BAD", b, t, ps, v, why, "rc", r.returncode, r.stderr[:200])
print(f"runs={n} param_sets={len(sets)} nonempty={nonempty} bad={bad}")
