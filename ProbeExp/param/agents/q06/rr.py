# round-robin benchmark: rr.py <rounds> <reps> "<label>|ENV=..|binary args..." ...
import subprocess, sys, os, re, statistics
rounds, reps = int(sys.argv[1]), sys.argv[2]
cfgs = sys.argv[3:]
res = {c: [] for c in cfgs}
for r in range(rounds):
    for c in cfgs:
        label, env, cmd = c.split("|")
        e = dict(os.environ)
        for kv in env.split():
            k, v = kv.split("="); e[k] = v
        out = subprocess.run(["./bench", reps] + cmd.split(), capture_output=True, text=True, env=e).stdout
        m = re.search(r"min (\d+) us\s+med (\d+)", out)
        res[c].append((int(m.group(1)), int(m.group(2))))
for c in cfgs:
    mins = [a for a, b in res[c]]; meds = [b for a, b in res[c]]
    print(f"{c.split('|')[0]:30s} min {min(mins):6d}  median-of-mins {int(statistics.median(mins)):6d}  median-of-meds {int(statistics.median(meds)):6d}")
