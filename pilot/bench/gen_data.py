#!/usr/bin/env python3
"""Generate TPC-H at a given scale factor with DuckDB's dbgen, then export every
table as (a) pipe-delimited text without header and (b) JSON Lines.
Usage: gen_data.py <sf> <out_dir>"""
import duckdb, os, sys, time

sf = float(sys.argv[1]); out = sys.argv[2]
os.makedirs(f"{out}/csv", exist_ok=True); os.makedirs(f"{out}/jsonl", exist_ok=True)
db = f"{out}/tpch.duckdb"
fresh = not os.path.exists(db)   # reuse an existing database: dbgen is deterministic per scale factor
con = duckdb.connect(db)
con.execute("LOAD tpch")
if fresh:
    t = time.time(); con.execute(f"CALL dbgen(sf={sf})"); print(f"dbgen sf={sf}: {time.time()-t:.1f}s", flush=True)
tables = [r[0] for r in con.execute("select table_name from information_schema.tables where table_schema='main' order by 1").fetchall()]
for tb in tables:
    t = time.time()
    con.execute(f"COPY {tb} TO '{out}/csv/{tb}.tbl' (FORMAT csv, DELIMITER '|', HEADER false, QUOTE '', ESCAPE '')")
    t1 = time.time()
    con.execute(f"COPY {tb} TO '{out}/jsonl/{tb}.jsonl' (FORMAT json)")
    n = con.execute(f"select count(*) from {tb}").fetchone()[0]
    print(f"{tb:9s} rows={n:>10d} csv={time.time()-t - (time.time()-t1):.1f}s jsonl={time.time()-t1:.1f}s", flush=True)
con.execute("CHECKPOINT"); con.close()
