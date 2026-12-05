#!/usr/bin/env python3
"""Baseline for E2: DuckDB with a workload-aware physical design.   build_duck_wide.py <sf>
One denormalised table `wide` = lineitem joined with its order, customer, part, supplier nation and partsupp row, holding
the columns the five queries need, sorted like the agent's store (order date, order key, line number). The joins the
agent's store resolves at load time are thus also resolved at load time for DuckDB. Queries: bench/wide_queries/."""
import duckdb, os, sys, time
ds = sys.argv[1]
X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
src = os.path.abspath(f"{X}/../pilot/data/{ds}/tpch.duckdb"); dst = f"{X}/stores/duck_wide_{ds}.duckdb"
for f in (dst, dst + ".wal"):
    if os.path.exists(f): os.remove(f)
con = duckdb.connect(dst); con.execute("SET threads=32"); con.execute(f"ATTACH '{src}' AS s (READ_ONLY)")
t0 = time.perf_counter()
con.execute("""CREATE TABLE wide AS
  SELECT l_orderkey, l_linenumber, l_quantity, l_extendedprice, l_discount, l_tax, l_returnflag, l_linestatus, l_shipdate,
         o_orderdate, o_shippriority, o_totalprice, o_custkey, c_name, c_mktsegment, p_name, n_name, ps_supplycost
  FROM s.lineitem JOIN s.orders ON l_orderkey = o_orderkey JOIN s.customer ON o_custkey = c_custkey
       JOIN s.part ON l_partkey = p_partkey JOIN s.supplier ON l_suppkey = s_suppkey JOIN s.nation ON s_nationkey = n_nationkey
       JOIN s.partsupp ON ps_partkey = l_partkey AND ps_suppkey = l_suppkey
  ORDER BY o_orderdate, l_orderkey, l_linenumber""")
con.execute("CHECKPOINT"); con.close()
print(ds, "wide table built in", round(time.perf_counter() - t0, 1), "s,", round(os.path.getsize(dst) / 1e9, 2), "GB")
