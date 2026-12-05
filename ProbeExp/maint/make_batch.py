#!/usr/bin/env python3
"""Make a change batch for a TPC-H data set and the data set that results from applying it.
   make_batch.py <dataset_dir> <fraction> <seed> <out_dir> [--extreme]
<dataset_dir> has csv/*.tbl and tpch.duckdb.  Writes
   <out_dir>/batch/orders.ins.tbl     new orders (.tbl format); their keys do not exist yet
   <out_dir>/batch/lineitem.ins.tbl   the lineitems of the new orders (parts and suppliers exist; (partkey, suppkey) exists in partsupp)
   <out_dir>/batch/orders.del.keys    one o_orderkey per line: delete these orders and all their lineitems
   <out_dir>/after/csv/*.tbl          the full data set after the batch (unchanged tables are symlinks)
   <out_dir>/after/tpch.duckdb        DuckDB database of the data set after the batch (oracle for queries)
New orders are copies of randomly chosen orders with a new key (max key + old key), a new date for part of them and, with
--extreme, values outside the previous ranges (quantity 100000.50, dates in 1850 / 2150, very large prices), so that
column encodings and recorded facts of a store may have to change."""
import os, shutil, sys
import duckdb

TABLES = ["region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem"]


def main():
    ds, frac, seed, out = os.path.abspath(sys.argv[1]), float(sys.argv[2]), int(sys.argv[3]), os.path.abspath(sys.argv[4])
    extreme = "--extreme" in sys.argv
    shutil.rmtree(out, ignore_errors=True); os.makedirs(f"{out}/batch"); os.makedirs(f"{out}/after/csv")
    db = f"{out}/after/tpch.duckdb"
    shutil.copyfile(f"{ds}/tpch.duckdb", db)
    con = duckdb.connect(db); con.execute("SET threads=16")
    n = con.execute("SELECT count(*) FROM orders").fetchone()[0]; k = max(1, int(n * frac))
    mx = con.execute("SELECT max(o_orderkey) FROM orders").fetchone()[0]
    con.execute(f"CREATE TEMP TABLE ins_keys AS SELECT o_orderkey AS k FROM orders USING SAMPLE reservoir({k} ROWS) REPEATABLE ({seed})")
    con.execute(f"CREATE TEMP TABLE del_keys AS SELECT o_orderkey AS k FROM orders WHERE o_orderkey NOT IN (SELECT k FROM ins_keys) "
                f"USING SAMPLE reservoir({k} ROWS) REPEATABLE ({seed + 1})")
    shift = "(hash(o_orderkey) % 400)::INTEGER - 200"                       # move half of the new orders by up to 200 days
    odate = f"CASE WHEN hash(o_orderkey) % 2 = 0 THEN o_orderdate + {shift} ELSE o_orderdate END"
    if extreme:
        odate = f"CASE hash(o_orderkey) % 50 WHEN 0 THEN DATE '1850-03-01' WHEN 1 THEN DATE '2150-11-30' ELSE {odate} END"
    con.execute(f"""CREATE TEMP TABLE new_orders AS SELECT o_orderkey + {mx} AS o_orderkey, o_custkey, o_orderstatus, o_totalprice,
        {odate} AS o_orderdate, o_orderpriority, o_clerk, o_shippriority, o_comment FROM orders WHERE o_orderkey IN (SELECT k FROM ins_keys)""")
    qty = "l_quantity"; price = "l_extendedprice"; sdate = "l_shipdate"
    if extreme:
        qty = "(CASE WHEN hash(l_orderkey, l_linenumber) % 40 = 0 THEN 100000.50 ELSE l_quantity END)::DECIMAL(15,2)"
        price = "(CASE WHEN hash(l_orderkey, l_linenumber) % 40 = 1 THEN 98765432109.87 ELSE l_extendedprice END)::DECIMAL(15,2)"
        sdate = "CASE WHEN hash(l_orderkey, l_linenumber) % 40 = 2 THEN DATE '1901-01-01' ELSE l_shipdate END"
    con.execute(f"""CREATE TEMP TABLE new_lineitem AS SELECT l_orderkey + {mx} AS l_orderkey, l_partkey, l_suppkey, l_linenumber,
        {qty} AS l_quantity, {price} AS l_extendedprice, l_discount, l_tax, l_returnflag, l_linestatus, {sdate} AS l_shipdate,
        l_commitdate, l_receiptdate, l_shipinstruct, l_shipmode, l_comment FROM lineitem WHERE l_orderkey IN (SELECT k FROM ins_keys)""")
    opt = "(FORMAT csv, DELIMITER '|', HEADER false, QUOTE '', ESCAPE '')"
    con.execute(f"COPY new_orders TO '{out}/batch/orders.ins.tbl' {opt}")
    con.execute(f"COPY new_lineitem TO '{out}/batch/lineitem.ins.tbl' {opt}")
    con.execute(f"COPY (SELECT k FROM del_keys ORDER BY hash(k)) TO '{out}/batch/orders.del.keys' {opt}")
    con.execute("BEGIN TRANSACTION")
    con.execute("DELETE FROM lineitem WHERE l_orderkey IN (SELECT k FROM del_keys)")
    con.execute("DELETE FROM orders WHERE o_orderkey IN (SELECT k FROM del_keys)")
    con.execute("INSERT INTO orders SELECT * FROM new_orders"); con.execute("INSERT INTO lineitem SELECT * FROM new_lineitem")
    con.execute("COMMIT")
    for t in TABLES:
        if t in ("orders", "lineitem"): con.execute(f"COPY {t} TO '{out}/after/csv/{t}.tbl' {opt}")
        else: os.symlink(f"{ds}/csv/{t}.tbl", f"{out}/after/csv/{t}.tbl")
    stats = con.execute("SELECT (SELECT count(*) FROM new_orders), (SELECT count(*) FROM new_lineitem), (SELECT count(*) FROM del_keys), "
                        "(SELECT count(*) FROM orders), (SELECT count(*) FROM lineitem)").fetchone()
    con.execute("CHECKPOINT"); con.close()
    print(f"batch: +{stats[0]} orders, +{stats[1]} lineitems, -{stats[2]} orders; after: {stats[3]} orders, {stats[4]} lineitems")


if __name__ == "__main__":
    main()
