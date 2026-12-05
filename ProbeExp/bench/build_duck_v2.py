#!/usr/bin/env python3
"""Rewrite the DuckDB baseline databases with the DuckDB release under test, so that it runs on files in its own storage
version (COPY FROM DATABASE keeps schema, constraints and row order).   .venv/bin/python bench/build_duck_v2.py
x.duckdb -> x.v2.duckdb; the benchmark scripts use the copy when DUCK_FILE_SUFFIX=.v2."""
import os, sys, time
import duckdb
X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
FILES = [f"{X}/../pilot/data/sf10/tpch.duckdb", f"{X}/stores/duck_wide_sf10.duckdb", f"{X}/b3_pumps/data/s10/pumps.duckdb",
         f"{X}/b4_hits/data/h10/hits.duckdb", f"{X}/../pilot/data/sf1/tpch.duckdb", f"{X}/b3_pumps/data/s1/pumps.duckdb"]
print("duckdb", duckdb.__version__)
for old in FILES:
    old = os.path.realpath(old); new = old[:-7] + ".v2.duckdb"
    for f in (new, new + ".wal"):
        if os.path.exists(f): os.remove(f)
    t0 = time.time(); con = duckdb.connect(); con.execute("SET threads=16")
    con.execute(f"ATTACH '{old}' AS o (READ_ONLY)"); con.execute(f"ATTACH '{new}' AS n")
    con.execute("COPY FROM DATABASE o TO n"); con.execute("CHECKPOINT n")
    rows = {t: (con.execute(f'SELECT count(*) FROM o."{t}"').fetchone()[0], con.execute(f'SELECT count(*) FROM n."{t}"').fetchone()[0])
            for (t,) in con.execute("SELECT table_name FROM information_schema.tables WHERE table_catalog = 'o'").fetchall()}
    con.close()
    assert all(a == b for a, b in rows.values()), rows
    print(f"{os.path.relpath(new, X)}: {os.path.getsize(old) / 1e9:.2f} GB -> {os.path.getsize(new) / 1e9:.2f} GB, {len(rows)} tables, {time.time() - t0:.0f} s", flush=True)
