#!/usr/bin/env python3
# bench.py <bin> <store> <threads> <reps> -- min wall time (ms) per param set, via posix_spawn + wait4
import os, sys, time
binp, store, th, reps = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
sets = [["BUILDING","1995-03-15","1995-03-15"], ["MACHINERY","1993-01-01","1996-06-01"], ["HOUSEHOLD","1998-08-01","1992-01-01"],
        ["AUTOMOBILE","1996-07-01","1995-01-01"], ["FURNITURE","1992-06-01","1992-03-01"], ["NOPE","1995-03-15","1995-03-15"]]
dn = os.open("/dev/null", os.O_WRONLY)
tot = 0
for p in sets:
    best = 1e9
    for _ in range(reps):
        t0 = time.perf_counter()
        pid = os.posix_spawn(binp, [binp, store, th] + p, os.environ, file_actions=[(os.POSIX_SPAWN_DUP2, dn, 1)])
        os.waitpid(pid, 0)
        best = min(best, time.perf_counter() - t0)
    tot += best
    print(f"{' '.join(p):40s} {best*1e3:8.3f} ms")
print(f"mean {tot/len(sets)*1e3:.3f} ms")
