#!/usr/bin/env python3
"""gen10x.py <sf1_csv> <out>: 10x orders/lineitem (SF1 replicated with order key + i*6000000; dimension tables shared)
and a 0.1% batch like make_batch.py (15000 deletes, 15000 inserted copies with key + 60000000, half re-dated by up
to +-200 days). Writes <out>/base/csv, <out>/batch, <out>/after/csv."""
import os, sys, random, datetime, subprocess
from multiprocessing import Pool
src, out = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
R, OFF, NEWOFF = 10, 6000000, 60000000
def keys():
    with open(f"{src}/orders.tbl", "rb") as f: return [int(l.split(b"|", 1)[0]) for l in f]
def part(i, dels, ins):
    d = {k for (r, k) in dels if r == i}; s = {k: nk for (r, k, nk) in ins if r == i}
    newdate = {}
    for t in ("orders", "lineitem"):
        with open(f"{src}/{t}.tbl", "rb") as f, open(f"{out}/tmp/{t}.base.{i}", "wb") as gb, \
             open(f"{out}/tmp/{t}.after.{i}", "wb") as ga, open(f"{out}/tmp/{t}.ins.{i}", "wb") as gi:
            for l in f:
                k, rest = l.split(b"|", 1)
                k = int(k); line = b"%d|" % (k + i * OFF) + rest
                gb.write(line)
                if k not in d: ga.write(line)
                if k in s:
                    nk = s[k]
                    if t == "orders":
                        fs = rest.split(b"|")
                        if nk % 2 == 0:
                            dt = datetime.date.fromisoformat(fs[3].decode()) + datetime.timedelta(days=(nk * 7919 % 400) - 200)
                            fs[3] = dt.isoformat().encode()
                        rest = b"|".join(fs)
                    gi.write(b"%d|" % nk + rest)
    return i
if __name__ == "__main__":
    os.makedirs(f"{out}/tmp", exist_ok=True)
    for d in ("base/csv", "after/csv", "batch"): os.makedirs(f"{out}/{d}", exist_ok=True)
    K = keys(); rnd = random.Random(42)
    allpairs = rnd.sample(range(len(K) * R), 30000)
    pairs = [(p // len(K), K[p % len(K)]) for p in allpairs]
    dels, insp = pairs[:15000], pairs[15000:]
    ins = [(r, k, k + r * OFF + NEWOFF) for (r, k) in insp]
    with Pool(R) as p: p.starmap(part, [(i, dels, ins) for i in range(R)])
    for t in ("orders", "lineitem"):
        subprocess.run(f"cat {out}/tmp/{t}.base.? > {out}/base/csv/{t}.tbl", shell=True, check=True)
        subprocess.run(f"cat {out}/tmp/{t}.ins.? > {out}/batch/{t}.ins.tbl", shell=True, check=True)
        subprocess.run(f"cat {out}/tmp/{t}.after.? {out}/batch/{t}.ins.tbl > {out}/after/csv/{t}.tbl", shell=True, check=True)
    with open(f"{out}/batch/orders.del.keys", "w") as f:
        for (r, k) in dels: f.write(f"{k + r * OFF}\n")
    for t in ("region", "nation", "supplier", "customer", "part", "partsupp"):
        for d in ("base", "after"): os.symlink(os.path.realpath(f"{src}/{t}.tbl"), f"{out}/{d}/csv/{t}.tbl")
    subprocess.run(f"rm -rf {out}/tmp", shell=True)
    print("done")
