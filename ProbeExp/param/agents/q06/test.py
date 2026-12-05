#!/usr/bin/env python3
# correctness sweep: random + extreme parameter sets, compared with the oracle (check.py logic, one DuckDB connection)
import random, subprocess, sys, os
P = "/path/to/AgentDB"
sys.path.insert(0, P + "/ProbeExp/param")
from check import compare
from oracle import expected
D = os.environ.get("DATA", P + "/pilot/data/sf1")
stores = sys.argv[1:] or [P + "/ProbeExp/stores/agent_sf1"]
random.seed(int(os.environ.get("SEED", "1")))
def rdate():
    y = random.randint(1990, 2000); m = random.randint(1, 12); d = random.randint(1, 28)
    return f"{y:04d}-{m:02d}-{d:02d}"
def rdec(lo, hi, digits=2):
    v = random.uniform(lo, hi); return f"{v:.{digits}f}"
sets = [["1994-01-01", "1995-01-01", "0.05", "0.07", "24"],
        ["1900-01-01", "2100-01-01", "-1", "1", "100"],          # everything
        ["1995-01-01", "1994-01-01", "0.05", "0.07", "24"],      # empty date range
        ["1994-01-01", "1995-01-01", "0.07", "0.05", "24"],      # empty discount range
        ["1994-01-01", "1995-01-01", "0.05", "0.07", "1"],       # empty quantity
        ["1994-01-01", "1995-01-01", "0.00", "0.00", "50"],      # sum 0 but rows exist
        ["1992-01-02", "1992-01-03", "0.00", "0.10", "51"],      # first ship day
        ["1998-12-01", "1998-12-02", "0.00", "0.10", "51"],      # last ship day
        ["-infinity", "infinity", "0.10", "0.10", "50.01"],
        ["1994-01-01", "1995-01-01", "0.055", "0.065", "24.005"],
        ["1994-01-01", "1995-01-01", "-0.005", "0.004999", "1e1"],
        ["1993-06-15", "1993-06-15", "0.05", "0.07", "24"],
        ["1998-08-01", "2010-01-01", "0.0", "0.1", "50"],
        ["1980-01-01", "1992-01-03", "0.0", "0.1", "50"],
        ["1992-01-01", "1999-01-01", "0.01", "0.09", "25.5"],
       ]
for _ in range(int(os.environ.get("NRAND", "40"))):
    a, b = rdate(), rdate()
    if random.random() < 0.7 and a > b: a, b = b, a
    c, d = rdec(-0.01, 0.11), rdec(-0.01, 0.11)
    if random.random() < 0.8 and c > d: c, d = d, c
    q = rdec(0, 52, random.choice([0, 1, 2, 3]))
    sets.append([a, b, c, d, q])
bad = 0
for st in stores:
    for ps in sets:
        types, exp = expected("q06", D, ps)
        for th in ("1", "32", "7"):
            r = subprocess.run([os.environ.get("BIN", "./q06"), st, th] + ps, capture_output=True, text=True)
            act = [ln.split("|") for ln in r.stdout.split("\n") if ln != ""]
            v, why = compare(types, exp, act)
            if v != "EXACT" or r.returncode != 0:
                bad += 1; print("BAD", st, th, ps, v, why, r.returncode, r.stderr[:200])
print("checked", len(sets), "param sets x", len(stores), "stores; bad =", bad)
