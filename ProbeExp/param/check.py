#!/usr/bin/env python3
"""Compare a program's output with the reference for one parameter set.
   check.py <qNN> <dataset_dir> <output_file | -> <param1> [<param2> ...]
EXACT (exit 0): every field equal; DECIMAL numerically identical, DOUBLE within 1e-9 relative, NULL printed as NULL.
APPROX (2): DECIMAL columns only within 1e-9.   FAIL (1): anything else."""
import os, sys
from decimal import Decimal, InvalidOperation
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from oracle import expected

REL = 1e-9
def close(a, b):
    a, b = float(a), float(b); return abs(a - b) <= REL * max(abs(a), abs(b)) + 1e-12

def field(typ, exp, act):
    if exp == act: return "exact"
    if exp == "NULL" or act == "NULL": return "fail"
    try:
        if typ.startswith("DECIMAL"):
            if Decimal(exp) == Decimal(act): return "exact"
            return "approx" if close(exp, act) else "fail"
        if typ in ("DOUBLE", "FLOAT"): return "exact" if close(exp, act) else "fail"
        if "INT" in typ: return "exact" if int(exp) == int(act) else "fail"
    except (InvalidOperation, ValueError):
        return "fail"
    return "fail"

def compare(types, exp_rows, act_rows):
    if len(exp_rows) != len(act_rows): return "FAIL", f"row count: expected {len(exp_rows)}, got {len(act_rows)}"
    worst = "exact"
    for i, (e, a) in enumerate(zip(exp_rows, act_rows)):
        if len(e) != len(a): return "FAIL", f"row {i+1}: expected {len(e)} fields, got {len(a)}: {'|'.join(a)[:200]}"
        for j, (t, x, y) in enumerate(zip(types, e, a)):
            r = field(t, x, y)
            if r == "fail": return "FAIL", f"row {i+1} col {j+1} ({t}): expected {x!r}, got {y!r}"
            if r == "approx": worst = "approx"
    return ("EXACT", "") if worst == "exact" else ("APPROX", "DECIMAL column(s) not exact")

if __name__ == "__main__":
    q, dataset, path = sys.argv[1:4]; params = sys.argv[4:]
    types, exp = expected(q, dataset, params)
    text = sys.stdin.read() if path == "-" else open(path).read()
    act = [ln.split("|") for ln in text.split("\n") if ln != ""]
    v, why = compare(types, exp, act)
    print(f"{v} {q} rows={len(act)} {why}".rstrip()); sys.exit({"EXACT": 0, "APPROX": 2, "FAIL": 1}[v])
