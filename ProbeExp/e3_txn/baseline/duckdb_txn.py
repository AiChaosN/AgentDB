#!/usr/bin/env python3
"""DuckDB baseline for E3 (semantics: ../TXN_SPEC.md; oracle: ../harness/ref.py).
   duckdb_txn.py load <csv_dir> <db_file>
   duckdb_txn.py run  <db_file> <stream> [max_lines]
DECIMAL(15,2) money, primary keys (ART indexes) on the keys, index on orders(o_custkey), one DuckDB transaction per
stream line, Python API with parameters. DuckDB fsyncs its WAL at every commit and has no setting to turn that off,
so for the default-durability comparison the database file is placed on tmpfs (/dev/shm)."""
import sys
import duckdb

COLS = {
    "customer": "c_custkey BIGINT PRIMARY KEY, c_name VARCHAR, c_address VARCHAR, c_nationkey INTEGER, c_phone VARCHAR, "
                "c_acctbal DECIMAL(15,2), c_mktsegment VARCHAR, c_comment VARCHAR",
    "orders": "o_orderkey BIGINT PRIMARY KEY, o_custkey BIGINT, o_orderstatus VARCHAR, o_totalprice DECIMAL(15,2), "
              "o_orderdate DATE, o_orderpriority VARCHAR, o_clerk VARCHAR, o_shippriority INTEGER, o_comment VARCHAR",
    "lineitem": "l_orderkey BIGINT, l_partkey BIGINT, l_suppkey BIGINT, l_linenumber BIGINT, l_quantity DECIMAL(15,2), "
                "l_extendedprice DECIMAL(15,2), l_discount DECIMAL(15,2), l_tax DECIMAL(15,2), l_returnflag VARCHAR, "
                "l_linestatus VARCHAR, l_shipdate DATE, l_commitdate DATE, l_receiptdate DATE, l_shipinstruct VARCHAR, "
                "l_shipmode VARCHAR, l_comment VARCHAR, PRIMARY KEY (l_orderkey, l_linenumber)",
}


def load(csv, db):
    con = duckdb.connect(db)
    for t, cols in COLS.items():
        con.execute(f"CREATE TABLE {t} ({cols})")
        defs = [c.split() for c in cols.split(", ") if len(c.split()) >= 2 and not c.startswith("PRIMARY")]
        names = [d[0] for d in defs]
        types = {d[0]: d[1] for d in defs}
        coldef = "{" + ", ".join(f"'{n}': '{types[n]}'" for n in names) + "}"
        con.execute(f"INSERT INTO {t} SELECT * FROM read_csv('{csv}/{t}.tbl', delim='|', header=false, quote='', "
                    f"escape='', auto_detect=false, columns={coldef})")
    con.execute("CREATE INDEX o_cust ON orders(o_custkey)")
    con.execute("CREATE TABLE seq AS SELECT max(o_orderkey) + 1 AS next_orderkey FROM orders")
    con.execute("CHECKPOINT")
    con.close()


def m(d):
    return f"{d:.2f}"


def run(db, stream, max_lines=None):
    con = duckdb.connect(db)
    out = []
    with open(stream) as f:
        for i, ln in enumerate(f):
            if max_lines is not None and i >= max_lines: break
            p = ln.rstrip("\n").split("|"); t = p[0]
            con.execute("BEGIN TRANSACTION")
            if t == "NO":
                ck = int(p[1])
                if con.execute("SELECT 1 FROM customer WHERE c_custkey=?", [ck]).fetchone() is None:
                    r = "NOCUST"
                else:
                    key = con.execute("SELECT next_orderkey FROM seq").fetchone()[0]
                    con.execute("UPDATE seq SET next_orderkey=next_orderkey+1")
                    items = [it.split(",") for it in p[5].split(";")]
                    con.executemany("INSERT INTO lineitem VALUES (?,?,?,?,?::DECIMAL(15,2),?::DECIMAL(15,2),?::DECIMAL(15,2),"
                                    "?::DECIMAL(15,2),'N','O',?::DATE,?::DATE,?::DATE,'NONE',?,'new line')",
                                    [[key, int(a[0]), int(a[1]), n, a[2], a[3], a[4], a[5], a[6], a[6], a[6], a[7]]
                                     for n, a in enumerate(items, 1)])
                    total = con.execute("SELECT sum(l_extendedprice) FROM lineitem WHERE l_orderkey=?", [key]).fetchone()[0]
                    con.execute("INSERT INTO orders VALUES (?,?,'O',?,?::DATE,?,?,0,'new order')", [key, ck, total, p[2], p[3], p[4]])
                    con.execute("UPDATE customer SET c_acctbal=c_acctbal-? WHERE c_custkey=?", [total, ck])
                    r = f"NO|{key}|{m(total)}"
            elif t == "PAY":
                ck = int(p[1])
                row = con.execute("UPDATE customer SET c_acctbal=c_acctbal+?::DECIMAL(15,2) WHERE c_custkey=? RETURNING c_acctbal",
                                  [p[2], ck]).fetchone()
                r = "NOCUST" if row is None else f"PAY|{m(row[0])}"
            elif t == "OS":
                ok = int(p[1])
                o = con.execute("SELECT o_custkey,o_orderstatus,o_totalprice,o_orderdate FROM orders WHERE o_orderkey=?", [ok]).fetchone()
                if o is None:
                    r = "NOTFOUND"
                else:
                    n, q, sd = con.execute("SELECT count(*), coalesce(sum(l_quantity), 0::DECIMAL(15,2)), max(l_shipdate) "
                                           "FROM lineitem WHERE l_orderkey=?", [ok]).fetchone()
                    r = f"OS|{o[0]}|{o[1]}|{m(o[2])}|{o[3].isoformat()}|{n}|{m(q)}|{sd.isoformat() if sd else ''}"
            elif t == "SHIP":
                ok = int(p[1])
                if con.execute("SELECT 1 FROM orders WHERE o_orderkey=?", [ok]).fetchone() is None:
                    r = "NOTFOUND"
                else:
                    n = con.execute("UPDATE lineitem SET l_linestatus='F', l_shipdate=?::DATE WHERE l_orderkey=? AND l_linestatus='O'",
                                    [p[2], ok]).fetchone()[0]
                    con.execute("UPDATE orders SET o_orderstatus='F' WHERE o_orderkey=?", [ok])
                    r = f"SHIP|{n}"
            elif t == "DEL":
                ok = int(p[1])
                o = con.execute("SELECT o_custkey, o_totalprice FROM orders WHERE o_orderkey=?", [ok]).fetchone()
                if o is None:
                    r = "NOTFOUND"
                else:
                    n = con.execute("DELETE FROM lineitem WHERE l_orderkey=?", [ok]).fetchone()[0]
                    con.execute("DELETE FROM orders WHERE o_orderkey=?", [ok])
                    con.execute("UPDATE customer SET c_acctbal=c_acctbal+? WHERE c_custkey=?", [o[1], o[0]])
                    r = f"DEL|{n}"
            elif t == "CO":
                ks = [str(k) for (k,) in con.execute("SELECT o_orderkey FROM orders WHERE o_custkey=? "
                                                     "ORDER BY o_orderdate DESC, o_orderkey DESC LIMIT ?", [int(p[1]), int(p[2])]).fetchall()]
                r = f"CO|{len(ks)}|{','.join(ks)}"
            else:
                raise SystemExit(f"bad line {i + 1}")
            con.execute("COMMIT")
            out.append(r)
    sys.stdout.write("".join(x + "\n" for x in out))
    con.close()


if __name__ == "__main__":
    if sys.argv[1] == "load": load(sys.argv[2], sys.argv[3])
    elif sys.argv[1] == "run": run(sys.argv[2], sys.argv[3], int(sys.argv[4]) if len(sys.argv) > 4 else None)
    else: raise SystemExit(__doc__)
