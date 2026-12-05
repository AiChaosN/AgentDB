#!/usr/bin/env python3
"""Ablation for E2: a DuckDB database with the E1 agent's row order (orders by (o_orderdate, o_orderkey), lineitem
grouped by order in that order, partsupp by part, the rest by primary key), so DuckDB's zone maps get the same
clustering the agent's store has.   build_duck_sorted.py <sf>"""
import duckdb, os, sys, time
ds = sys.argv[1]
X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
src = os.path.abspath(f"{X}/../pilot/data/{ds}/tpch.duckdb")
dst = f"{X}/stores/duck_sorted_{ds}.duckdb"
for f in (dst, dst + ".wal"):
    if os.path.exists(f): os.remove(f)
con = duckdb.connect(dst); con.execute("SET threads=32")
con.execute(f"ATTACH '{src}' AS s (READ_ONLY)")
t0 = time.perf_counter()
order = {"region": "r_regionkey", "nation": "n_nationkey", "supplier": "s_suppkey", "customer": "c_custkey",
         "part": "p_partkey", "partsupp": "ps_partkey, ps_suppkey", "orders": "o_orderdate, o_orderkey"}
for t, o in order.items():
    con.execute(f"CREATE TABLE {t} AS SELECT * FROM s.{t} ORDER BY {o}")
con.execute("CREATE TABLE lineitem AS SELECT l.* FROM s.lineitem l JOIN s.orders o ON l.l_orderkey = o.o_orderkey "
            "ORDER BY o.o_orderdate, o.o_orderkey, l.l_linenumber")
con.execute("CHECKPOINT"); con.close()
print(ds, "built in", round(time.perf_counter() - t0, 1), "s,", round(os.path.getsize(dst) / 1e9, 2), "GB")
