#!/usr/bin/env python3
"""Adversarial data sets for independent verification of generated code (round 4, item 2).
   gen_adv.py [variant ...]        writes ProbeExp/adv/data/<variant>/csv/*.tbl and .../tpch.duckdb (the oracle)
Every variant conforms to pilot/DATA.md but breaks properties that hold on dbgen output, so that the fast paths of the
generated programs (which rely on facts recorded per store) cannot be taken and their general paths must run:
  sparse   all keys remapped (k -> 7k+3, order keys -> 5k+11): no dense primary key anywhere
  wide     0.3% of the lineitems / orders / partsupp rows get extreme values: quantities of 100000.50, prices of +-10^10,
           discounts of 1.00, dates between 1850 and 2150 (ship dates before order dates) -> wider column encodings,
           different date-spread facts, sums that overflow 64-bit accumulators
  strings  75,000 distinct market segments (no dictionary), 40 x 20 return-flag / line-status values, duplicate nation
           names, part names with 'green' at the edges / in upper case / next to UTF-8, 1% of the orders without lineitems
  tiny     the orders with o_orderkey <= 200 and only the rows they reference (tables of a few dozen rows)
  single   one order
All derived deterministically from pilot/data/sf1/tpch.duckdb."""
import os, subprocess, sys, time
import duckdb

X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
SRC = os.path.abspath(f"{X}/../pilot/data/sf1/tpch.duckdb")
TABLES = ["region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem"]
D = "DECIMAL(15,2)"


def copy_all(con, except_=()):
    for t in TABLES:
        if t not in except_: con.execute(f"CREATE TABLE {t} AS SELECT * FROM s.{t}")


def sparse(con):
    k = lambda c: f"({c} * 7 + 3)"
    ok = lambda c: f"({c} * 5 + 11)"
    con.execute(f"CREATE TABLE region AS SELECT {k('r_regionkey')}::INTEGER AS r_regionkey, r_name, r_comment FROM s.region")
    con.execute(f"CREATE TABLE nation AS SELECT {k('n_nationkey')}::INTEGER AS n_nationkey, n_name, {k('n_regionkey')}::INTEGER AS n_regionkey, n_comment FROM s.nation")
    con.execute(f"CREATE TABLE supplier AS SELECT {k('s_suppkey')}::BIGINT AS s_suppkey, s_name, s_address, {k('s_nationkey')}::INTEGER AS s_nationkey, s_phone, s_acctbal, s_comment FROM s.supplier")
    con.execute(f"CREATE TABLE customer AS SELECT {k('c_custkey')}::BIGINT AS c_custkey, c_name, c_address, {k('c_nationkey')}::INTEGER AS c_nationkey, c_phone, c_acctbal, c_mktsegment, c_comment FROM s.customer")
    con.execute(f"CREATE TABLE part AS SELECT {k('p_partkey')}::BIGINT AS p_partkey, p_name, p_mfgr, p_brand, p_type, p_size, p_container, p_retailprice, p_comment FROM s.part")
    con.execute(f"CREATE TABLE partsupp AS SELECT {k('ps_partkey')}::BIGINT AS ps_partkey, {k('ps_suppkey')}::BIGINT AS ps_suppkey, ps_availqty, ps_supplycost, ps_comment FROM s.partsupp")
    con.execute(f"CREATE TABLE orders AS SELECT {ok('o_orderkey')}::BIGINT AS o_orderkey, {k('o_custkey')}::BIGINT AS o_custkey, o_orderstatus, o_totalprice, o_orderdate, o_orderpriority, o_clerk, o_shippriority, o_comment FROM s.orders")
    con.execute(f"CREATE TABLE lineitem AS SELECT {ok('l_orderkey')}::BIGINT AS l_orderkey, {k('l_partkey')}::BIGINT AS l_partkey, {k('l_suppkey')}::BIGINT AS l_suppkey, l_linenumber, l_quantity, l_extendedprice, l_discount, l_tax, l_returnflag, l_linestatus, l_shipdate, l_commitdate, l_receiptdate, l_shipinstruct, l_shipmode, l_comment FROM s.lineitem")


def wide(con):
    copy_all(con, except_=("lineitem", "orders", "partsupp"))
    con.execute(f"""CREATE TABLE lineitem AS
      WITH h AS (SELECT *, hash(l_orderkey, l_linenumber) AS hh FROM s.lineitem)
      SELECT l_orderkey, l_partkey, l_suppkey, l_linenumber,
        (CASE hh % 1000 WHEN 0 THEN 100000.50 WHEN 1 THEN 0.01 ELSE l_quantity END)::{D} AS l_quantity,
        (CASE hh % 1000 WHEN 0 THEN 9876543210.99 WHEN 1 THEN -1234567890.12 ELSE l_extendedprice END)::{D} AS l_extendedprice,
        (CASE hh % 1000 WHEN 0 THEN 1.00 WHEN 1 THEN 0.00 ELSE l_discount END)::{D} AS l_discount,
        (CASE hh % 1000 WHEN 0 THEN 2.50 WHEN 1 THEN 0.00 ELSE l_tax END)::{D} AS l_tax,
        l_returnflag, l_linestatus,
        CASE WHEN hh % 1000 = 2 THEN DATE '1900-01-01' + ((hh // 1000) % 73000)::INTEGER ELSE l_shipdate END AS l_shipdate,
        CASE WHEN hh % 1000 = 2 THEN DATE '1900-01-01' + ((hh // 7000) % 73000)::INTEGER ELSE l_commitdate END AS l_commitdate,
        CASE WHEN hh % 1000 = 2 THEN DATE '1900-01-01' + ((hh // 9000) % 73000)::INTEGER ELSE l_receiptdate END AS l_receiptdate,
        l_shipinstruct, l_shipmode, l_comment FROM h""")
    con.execute(f"""CREATE TABLE orders AS
      WITH h AS (SELECT *, hash(o_orderkey) AS hh FROM s.orders)
      SELECT o_orderkey, o_custkey, o_orderstatus,
        (CASE WHEN hh % 1000 = 2 THEN -9999999999.99 ELSE o_totalprice END)::{D} AS o_totalprice,
        CASE hh % 1000 WHEN 0 THEN DATE '2150-06-15' WHEN 1 THEN DATE '1850-02-28' ELSE o_orderdate END AS o_orderdate,
        o_orderpriority, o_clerk, o_shippriority, o_comment FROM h""")
    con.execute(f"""CREATE TABLE partsupp AS SELECT ps_partkey, ps_suppkey, ps_availqty,
        (CASE WHEN hash(ps_partkey, ps_suppkey) % 1000 = 0 THEN 8888888888.88 ELSE ps_supplycost END)::{D} AS ps_supplycost,
        ps_comment FROM s.partsupp""")


def strings(con):
    copy_all(con, except_=("lineitem", "customer", "nation", "part"))
    con.execute("""CREATE TABLE customer AS SELECT c_custkey, c_name, c_address, c_nationkey, c_phone, c_acctbal,
        CASE WHEN c_custkey % 2 = 0 THEN 'S' || c_custkey ELSE c_mktsegment END AS c_mktsegment, c_comment FROM s.customer""")
    con.execute("""CREATE TABLE nation AS SELECT n_nationkey,
        CASE WHEN n_nationkey IN (3, 4, 5) THEN 'DUPLICATE' WHEN n_nationkey = 8 THEN 'GERMANY' ELSE n_name END AS n_name,
        n_regionkey, n_comment FROM s.nation""")
    con.execute("""CREATE TABLE part AS SELECT p_partkey,
        CASE p_partkey % 97 WHEN 0 THEN 'green' WHEN 1 THEN 'x green' WHEN 2 THEN 'green x' WHEN 3 THEN 'GREEN Green gReen'
             WHEN 4 THEN 'gree n gre en' WHEN 5 THEN 'grün green blau' WHEN 6 THEN 'greengreengreen' WHEN 7 THEN 'gree'
             ELSE p_name END AS p_name,
        p_mfgr, p_brand, p_type, p_size, p_container, p_retailprice, p_comment FROM s.part""")
    con.execute("""CREATE TABLE lineitem AS
      WITH h AS (SELECT *, hash(l_orderkey, l_linenumber) AS hh FROM s.lineitem WHERE l_orderkey % 100 <> 7)
      SELECT l_orderkey, l_partkey, l_suppkey, l_linenumber, l_quantity, l_extendedprice, l_discount, l_tax,
        chr(48 + (hh % 40)::INTEGER) AS l_returnflag, chr(97 + ((hh // 40) % 20)::INTEGER) AS l_linestatus,
        l_shipdate, l_commitdate, l_receiptdate, l_shipinstruct, l_shipmode, l_comment FROM h""")


def subset(con, pred):
    con.execute(f"CREATE TABLE orders AS SELECT * FROM s.orders WHERE {pred('o_orderkey')}")
    con.execute(f"CREATE TABLE lineitem AS SELECT * FROM s.lineitem WHERE {pred('l_orderkey')}")
    con.execute("CREATE TABLE partsupp AS SELECT * FROM s.partsupp WHERE (ps_partkey, ps_suppkey) IN (SELECT (l_partkey, l_suppkey) FROM lineitem)")
    con.execute("CREATE TABLE part AS SELECT * FROM s.part WHERE p_partkey IN (SELECT l_partkey FROM lineitem)")
    con.execute("CREATE TABLE supplier AS SELECT * FROM s.supplier WHERE s_suppkey IN (SELECT l_suppkey FROM lineitem)")
    con.execute("CREATE TABLE customer AS SELECT * FROM s.customer WHERE c_custkey IN (SELECT o_custkey FROM orders)")
    con.execute("CREATE TABLE nation AS SELECT * FROM s.nation"); con.execute("CREATE TABLE region AS SELECT * FROM s.region")


VARIANTS = {"sparse": sparse, "wide": wide, "strings": strings,
            "tiny": lambda c: subset(c, lambda k: f"{k} <= 200"), "single": lambda c: subset(c, lambda k: f"{k} = 1")}


def main():
    for v in (sys.argv[1:] or list(VARIANTS)):
        out = f"{X}/adv/data/adv_{v}"; os.makedirs(f"{out}/csv", exist_ok=True)
        db = f"{out}/tpch.duckdb"
        for f in (db, db + ".wal"):
            if os.path.exists(f): os.remove(f)
        con = duckdb.connect(db); con.execute("SET threads=16"); con.execute(f"ATTACH '{SRC}' AS s (READ_ONLY)")
        t0 = time.time(); VARIANTS[v](con)
        for t in TABLES:
            con.execute(f"COPY (SELECT * FROM {t}) TO '{out}/csv/{t}.tbl' (FORMAT csv, DELIMITER '|', HEADER false, QUOTE '', ESCAPE '')")
        rows = {t: con.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in TABLES}
        con.execute("DETACH s"); con.execute("CHECKPOINT"); con.close()
        q = subprocess.run(f"cat {out}/csv/*.tbl | grep -c '\"'", shell=True, capture_output=True, text=True).stdout.strip()
        print(f"adv_{v}: {time.time() - t0:.1f} s, rows {rows}, lines containing a quote character: {q}", flush=True)


if __name__ == "__main__":
    main()
