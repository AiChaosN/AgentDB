#!/usr/bin/env python3
"""B3: compare a program's output with the DuckDB reference.   check.py <uN> <dataset_dir> <output_file | ->
Verdicts: EXACT (exit 0) / APPROX (2) / FAIL (1), same rules as the TPC-H checker."""
import os, sys
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "..", "pilot", "bench"))
from check import compare  # noqa: E402
sys.path.insert(0, HERE)
import importlib.util
spec = importlib.util.spec_from_file_location("b3oracle", os.path.join(HERE, "oracle.py")); b3 = importlib.util.module_from_spec(spec); spec.loader.exec_module(b3)
q, dataset, path = sys.argv[1:4]
types, exp = b3.expected(q, dataset)
text = sys.stdin.read() if path == "-" else open(path).read()
act = [ln.split("|") for ln in text.split("\n") if ln != ""]
v, why = compare(types, exp, act)
print(f"{v} {q} rows={len(act)} {why}".rstrip()); sys.exit({"EXACT": 0, "APPROX": 2, "FAIL": 1}[v])
