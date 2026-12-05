#!/usr/bin/env python3
# run a -DTIMING binary N times; print per-stage minimum / median (us since process start as seen by main()).
import subprocess, sys, statistics
n = int(sys.argv[1]); cmd = sys.argv[2:]
acc = {}; order = []
for _ in range(n):
    err = subprocess.run(cmd, capture_output=True, text=True).stderr
    for ln in err.splitlines():
        p = ln.split()
        if len(p) >= 3 and p[2] == "us":
            if p[0] not in acc: acc[p[0]] = []; order.append(p[0])
            acc[p[0]].append(float(p[1]))
print("  ".join(f"{k}:{min(acc[k]):.0f}/{statistics.median(acc[k]):.0f}" for k in order))
