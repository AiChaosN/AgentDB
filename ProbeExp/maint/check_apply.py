#!/usr/bin/env python3
"""Acceptance check for ./apply:  check_apply.py <store_after_apply> <after_csv_dir> [--keep]
Builds the reference store with the storage agent's `load` from <after_csv_dir> and compares the two directories byte for
byte. Prints IDENTICAL, or the differing files (and the first differing catalog lines)."""
import os, shutil, subprocess, sys, tempfile
X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
store, csv = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
ref = tempfile.mkdtemp(prefix="ref_store_", dir=os.path.dirname(store)); os.rmdir(ref)
p = subprocess.run([f"{X}/e1_ingest/agent/load", csv, ref, "32"], capture_output=True, text=True)
if p.returncode != 0: print("reference load failed:", p.stderr[-300:]); sys.exit(2)
d = subprocess.run(["diff", "-rq", ref, store], capture_output=True, text=True)
if d.returncode == 0: print("IDENTICAL"); rc = 0
else:
    lines = d.stdout.strip().split("\n"); print(f"DIFFERENT: {len(lines)} entries differ"); print("\n".join(lines[:15]))
    c = subprocess.run(["bash", "-c", f"diff '{ref}/catalog.txt' '{store}/catalog.txt' | head -12"], capture_output=True, text=True).stdout
    if c: print("catalog.txt:\n" + c)
    rc = 1
if "--keep" not in sys.argv: shutil.rmtree(ref, ignore_errors=True)
else: print("reference store kept at", ref)
sys.exit(rc)
