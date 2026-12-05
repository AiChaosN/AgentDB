#!/usr/bin/env python3
# test.py <store_dir> <dataset_dir> <n_random> [threads...] -- compare ./q03 with the oracle on fixed + random params
import os, random, subprocess, sys, datetime
sys.path.insert(0, "/path/to/AgentDB/ProbeExp/param")
from oracle import expected
from check import compare

store, data, nr = sys.argv[1], sys.argv[2], int(sys.argv[3])
threads = [int(t) for t in sys.argv[4:]] or [1, 32]
here = os.path.dirname(os.path.abspath(__file__))
segs = ["BUILDING", "AUTOMOBILE", "MACHINERY", "HOUSEHOLD", "FURNITURE", "NOPE", "", "building", "BUILDING "]
fixed = [["BUILDING", "1995-03-15", "1995-03-15"], ["BUILDING", "1900-01-01", "1900-01-01"],
         ["BUILDING", "2100-01-01", "1900-01-01"], ["FURNITURE", "2100-01-01", "2100-01-01"],
         ["NOPE", "1995-03-15", "1995-03-15"], ["MACHINERY", "1992-01-02", "1991-01-01"],
         ["AUTOMOBILE", "1998-08-03", "1998-08-01"], ["HOUSEHOLD", "1998-12-31", "1998-12-01"],
         ["HOUSEHOLD", "1993-06-01", "1997-01-01"], ["BUILDING", "1992-01-01", "1992-01-01"],
         ["BUILDING", "1992-01-02", "1992-01-01"], ["", "1995-03-15", "1995-03-15"]]
rnd = random.Random(int(os.environ.get("SEED", "1")))
def rdate():
    d0 = datetime.date(1991, 6, 1); return (d0 + datetime.timedelta(days=rnd.randint(0, 8 * 365))).isoformat()
sets = fixed + [[rnd.choice(segs[:6]), rdate(), rdate()] for _ in range(nr)]
bad = 0
for p in sets:
    types, exp = expected("q03", data, p)
    for t in threads:
        r = subprocess.run([os.environ.get("BIN", os.path.join(here, "q03")), store, str(t)] + p, capture_output=True, text=True)
        act = [ln.split("|") for ln in r.stdout.split("\n") if ln != ""]
        v, why = compare(types, exp, act)
        if v != "EXACT" or r.returncode != 0:
            bad += 1; print("BAD", p, t, v, why, r.returncode, r.stderr[:200])
print(f"{len(sets)} param sets x {threads}: {bad} failures")
