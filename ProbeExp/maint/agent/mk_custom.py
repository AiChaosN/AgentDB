#!/usr/bin/env python3
"""Hand-made edge batches for testing apply:  mk_custom.py <kind> <base_csv_dir> <src_batch_dir> <out_dir>
kind: insonly (src inserts, no deletes) | delonly (src deletes, no inserts) | empty | undo (delete every order the src
batch inserted).  Writes <out>/batch/* and <out>/after/csv/*.tbl (unchanged tables are symlinks)."""
import os, sys, shutil
kind, base, src, out = sys.argv[1], os.path.abspath(sys.argv[2]), os.path.abspath(sys.argv[3]), os.path.abspath(sys.argv[4])
shutil.rmtree(out, ignore_errors=True); os.makedirs(f"{out}/batch"); os.makedirs(f"{out}/after/csv")
T = ["region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem"]
for t in T:
    if t not in ("orders", "lineitem"): os.symlink(os.path.realpath(f"{base}/{t}.tbl"), f"{out}/after/csv/{t}.tbl")
def rd(p): return open(p, "rb").read() if os.path.exists(p) else b""
ins_o, ins_l, dk = rd(f"{src}/batch/orders.ins.tbl"), rd(f"{src}/batch/lineitem.ins.tbl"), rd(f"{src}/batch/orders.del.keys")
if kind == "insonly": dk = b""
elif kind == "delonly": ins_o = ins_l = b""
elif kind == "empty": ins_o = ins_l = dk = b""
elif kind == "undo":
    dk = b"".join(l.split(b"|")[0] + b"\n" for l in ins_o.splitlines()); ins_o = ins_l = b""
open(f"{out}/batch/orders.ins.tbl", "wb").write(ins_o); open(f"{out}/batch/lineitem.ins.tbl", "wb").write(ins_l)
open(f"{out}/batch/orders.del.keys", "wb").write(dk)
dels = set(dk.split())
for t, ins in (("orders", ins_o), ("lineitem", ins_l)):
    with open(f"{base}/{t}.tbl", "rb") as f, open(f"{out}/after/csv/{t}.tbl", "wb") as g:
        for l in f:
            if l.split(b"|", 1)[0] not in dels: g.write(l)
        g.write(ins)
print(kind, "done:", len(ins_o.splitlines()), "orders in,", len(dels), "keys out")
