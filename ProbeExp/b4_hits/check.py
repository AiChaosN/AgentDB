#!/usr/bin/env python3
"""B4: compare a program's output with the reference.   check.py <hN> <dataset_dir> <output_file | -> [<param> ...]
EXACT (exit 0): every field equal (bytes for strings, numerically for numbers, DOUBLE within 1e-9 relative, NULL as NULL).
FAIL (1) otherwise."""
import os, sys
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE)
from oracle import expected

def field(typ, e, a):
    if e == a: return True
    if e == b"NULL" or a == b"NULL": return False
    try:
        if typ in ("DOUBLE", "FLOAT"):
            x, y = float(e), float(a); return abs(x - y) <= 1e-9 * max(abs(x), abs(y)) + 1e-12
        if "INT" in typ or typ.startswith("DECIMAL"): return int(e) == int(a) if b"." not in e + a else float(e) == float(a)
    except ValueError:
        return False
    return False

def compare(types, exp, act):
    if len(exp) != len(act): return "FAIL", f"row count: expected {len(exp)}, got {len(act)}"
    for i, (e, a) in enumerate(zip(exp, act)):
        if len(e) != len(a): return "FAIL", f"row {i+1}: expected {len(e)} fields, got {len(a)}"
        for j, (t, x, y) in enumerate(zip(types, e, a)):
            if not field(t, x, y): return "FAIL", f"row {i+1} col {j+1} ({t}): expected {x[:80]!r}, got {y[:80]!r}"
    return "EXACT", ""

if __name__ == "__main__":
    q, dataset, path = sys.argv[1:4]; params = sys.argv[4:]
    types, exp = expected(q, dataset, params)
    data = sys.stdin.buffer.read() if path == "-" else open(path, "rb").read()
    act = [ln.split(b"\t") for ln in data.split(b"\n") if ln != b""]
    v, why = compare(types, exp, act)
    print(f"{v} {q} rows={len(act)} {why}".rstrip()); sys.exit(0 if v == "EXACT" else 1)
