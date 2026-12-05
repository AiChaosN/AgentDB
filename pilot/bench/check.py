#!/usr/bin/env python3
"""Compare a program's output with the DuckDB reference.
   check.py <qNN> <dataset_dir> <output_file | ->
Verdicts (exit code):
   EXACT  (0)  every field equal; DECIMAL columns numerically identical, DOUBLE columns within 1e-9 relative
   APPROX (2)  as EXACT except that DECIMAL columns are only within 1e-9 relative (inexact arithmetic)
   FAIL   (1)  anything else"""
import sys
from decimal import Decimal, InvalidOperation
from oracle import expected

REL = 1e-9

def close(a, b):
    a, b = float(a), float(b)
    return abs(a - b) <= REL * max(abs(a), abs(b)) + 1e-12

def field(typ, exp, act):
    """-> 'exact' | 'approx' | 'fail'"""
    try:
        if typ.startswith("DECIMAL"):
            if Decimal(exp) == Decimal(act): return "exact"
            return "approx" if close(exp, act) else "fail"
        if typ in ("DOUBLE", "FLOAT"):
            return "exact" if close(exp, act) else "fail"
        if "INT" in typ:
            return "exact" if int(exp) == int(act) else "fail"
    except (InvalidOperation, ValueError):
        return "fail"
    return "exact" if exp == act else "fail"

def compare(types, exp_rows, act_rows):
    if len(exp_rows) != len(act_rows):
        return "FAIL", f"row count: expected {len(exp_rows)}, got {len(act_rows)}"
    worst = "exact"
    for i, (e, a) in enumerate(zip(exp_rows, act_rows)):
        if len(e) != len(a):
            return "FAIL", f"row {i+1}: expected {len(e)} fields, got {len(a)}: {'|'.join(a)[:200]}"
        for j, (t, x, y) in enumerate(zip(types, e, a)):
            r = field(t, x, y)
            if r == "fail":
                return "FAIL", f"row {i+1} col {j+1} ({t}): expected {x!r}, got {y!r}"
            if r == "approx": worst = "approx"
    return ("EXACT", "") if worst == "exact" else ("APPROX", "DECIMAL column(s) not exact - use integer fixed-point arithmetic")

def main():
    q, dataset, path = sys.argv[1:4]
    types, exp_rows = expected(q, dataset)
    text = sys.stdin.read() if path == "-" else open(path).read()
    act_rows = [ln.split("|") for ln in text.split("\n") if ln != ""]
    verdict, why = compare(types, exp_rows, act_rows)
    if verdict == "FAIL":
        v2, _ = compare(types, sorted(exp_rows), sorted(act_rows))
        if v2 != "FAIL": why += "  (rows match as a set: ORDER BY is wrong)"
    print(f"{verdict} {q} rows={len(act_rows)} {why}".rstrip())
    sys.exit({"EXACT": 0, "APPROX": 2, "FAIL": 1}[verdict])

if __name__ == "__main__":
    main()
