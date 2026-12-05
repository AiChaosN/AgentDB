#!/usr/bin/env python3
"""Dev-only test driver: compares ./q01 (and optional other binaries) with the oracle for many cutoff dates."""
import sys, subprocess, random, datetime
P = "/path/to/AgentDB"
sys.path.insert(0, P + "/ProbeExp/param")
from oracle import expected
from check import compare
STORE = P + "/ProbeExp/stores/agent_sf1"
DATA = P + "/pilot/data/sf1"
bins = sys.argv[1].split(",")
nrand = int(sys.argv[2]) if len(sys.argv) > 2 else 20
threads = [int(x) for x in (sys.argv[3].split(",") if len(sys.argv) > 3 else ["1", "32"])]
dates = ["1998-09-02", "0001-01-01", "9999-12-31", "1970-01-01", "1991-12-31", "1992-01-01", "1992-01-02", "1992-01-03",
         "1992-01-04", "1992-02-29", "1995-06-16", "1995-06-17", "1995-06-18", "1998-11-30", "1998-12-01", "1998-12-02",
         "1998-08-02", "1996-02-29", "2000-02-29", "2059-09-18", "1880-04-14", "1994-01-01"]
rnd = random.Random(12345)
d0 = datetime.date(1991, 10, 1)
for _ in range(nrand):
    dates.append((d0 + datetime.timedelta(days=rnd.randrange(0, 2700))).isoformat())
bad = 0; n = 0
for d in dates:
    types, exp = expected("q01", DATA, [d])
    for b in bins:
        for t in threads:
            r = subprocess.run([b, STORE, str(t), d], capture_output=True, text=True)
            act = [ln.split("|") for ln in r.stdout.split("\n") if ln != ""]
            v, why = compare(types, exp, act)
            n += 1
            if v != "EXACT" or r.returncode != 0:
                bad += 1
                print("BAD", b, t, d, v, why, "rc", r.returncode, r.stderr[:200])
print(f"checked {n} runs over {len(dates)} dates, bad={bad}")
