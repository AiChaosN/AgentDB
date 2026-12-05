#!/usr/bin/env python3
"""Reference implementation of the E3 transaction semantics (../TXN_SPEC.md) on SQLite. It is the oracle, not a benchmark.
   ref.py load <csv_dir> <db_file>           initial load of customer, orders, lineitem
   ref.py run  <db_file> <stream> [max_lines] executes the stream, one result line per stream line on stdout
   ref.py dump <db_file>                      canonical dump of the three tables
Money is kept as integer cents, so all arithmetic is exact."""
import sqlite3, sys

SCHEMA = """
CREATE TABLE customer(c_custkey INTEGER PRIMARY KEY, c_name TEXT, c_address TEXT, c_nationkey INTEGER, c_phone TEXT,
  c_acctbal INTEGER, c_mktsegment TEXT, c_comment TEXT);
CREATE TABLE orders(o_orderkey INTEGER PRIMARY KEY, o_custkey INTEGER, o_orderstatus TEXT, o_totalprice INTEGER,
  o_orderdate TEXT, o_orderpriority TEXT, o_clerk TEXT, o_shippriority INTEGER, o_comment TEXT);
CREATE TABLE lineitem(l_orderkey INTEGER, l_partkey INTEGER, l_suppkey INTEGER, l_linenumber INTEGER, l_quantity INTEGER,
  l_extendedprice INTEGER, l_discount INTEGER, l_tax INTEGER, l_returnflag TEXT, l_linestatus TEXT, l_shipdate TEXT,
  l_commitdate TEXT, l_receiptdate TEXT, l_shipinstruct TEXT, l_shipmode TEXT, l_comment TEXT,
  PRIMARY KEY(l_orderkey, l_linenumber)) WITHOUT ROWID;
CREATE TABLE seq(next_orderkey INTEGER);
"""
MONEY = {"customer": {5}, "orders": {3}, "lineitem": {4, 5, 6, 7}}     # column positions holding DECIMAL(15,2)
INTS = {"customer": {0, 3}, "orders": {0, 1, 7}, "lineitem": {0, 1, 2, 3}}
NEW_O_COMMENT, NEW_L_COMMENT = "new order", "new line"


def cents(s):
    neg = s.startswith("-")
    if neg: s = s[1:]
    a, _, b = s.partition(".")
    v = int(a) * 100 + int((b + "00")[:2])
    return -v if neg else v


def money(c):
    s = "-" if c < 0 else ""
    c = abs(c)
    return f"{s}{c // 100}.{c % 100:02d}"


def connect(db):
    con = sqlite3.connect(db, isolation_level=None)
    con.execute("PRAGMA journal_mode=WAL"); con.execute("PRAGMA synchronous=OFF")
    con.execute("PRAGMA cache_size=-4000000"); con.execute("PRAGMA temp_store=MEMORY")
    return con


def load(csv_dir, db):
    con = connect(db)
    con.executescript(SCHEMA)
    con.execute("BEGIN")
    for t in ("customer", "orders", "lineitem"):
        m, ints = MONEY[t], INTS[t]
        def rows():
            with open(f"{csv_dir}/{t}.tbl", encoding="utf-8") as f:
                for ln in f:
                    v = ln.rstrip("\n").split("|")
                    yield [cents(x) if i in m else int(x) if i in ints else x for i, x in enumerate(v)]
        n = {"customer": 8, "orders": 9, "lineitem": 16}[t]
        con.executemany(f"INSERT INTO {t} VALUES ({','.join('?' * n)})", rows())
    con.execute("INSERT INTO seq SELECT max(o_orderkey) + 1 FROM orders")
    con.execute("CREATE INDEX o_cust ON orders(o_custkey, o_orderdate, o_orderkey)")
    con.execute("COMMIT")
    con.close()


def run(db, stream, max_lines=None, track=False):
    """track=True (only for testing the crash harness): record the line number of the last state-changing
    transaction in seq.last_line, inside that transaction."""
    con = connect(db)
    cur = con.cursor()
    out = []
    w = sys.stdout.write
    with open(stream, encoding="utf-8") as f:
        for i, ln in enumerate(f):
            if max_lines is not None and i >= max_lines: break
            p = ln.rstrip("\n").split("|")
            t = p[0]
            cur.execute("BEGIN IMMEDIATE")
            if t == "NO":
                ck = int(p[1])
                if cur.execute("SELECT 1 FROM customer WHERE c_custkey=?", (ck,)).fetchone() is None:
                    r = "NOCUST"
                else:
                    key = cur.execute("SELECT next_orderkey FROM seq").fetchone()[0]
                    cur.execute("UPDATE seq SET next_orderkey=next_orderkey+1")
                    total = 0
                    for ln_no, item in enumerate(p[5].split(";"), 1):
                        pk, sk, qty, price, disc, tax, sd, mode = item.split(",")
                        total += cents(price)
                        cur.execute("INSERT INTO lineitem VALUES (?,?,?,?,?,?,?,?,'N','O',?,?,?,'NONE',?,?)",
                                    (key, int(pk), int(sk), ln_no, cents(qty), cents(price), cents(disc), cents(tax),
                                     sd, sd, sd, mode, NEW_L_COMMENT))
                    cur.execute("INSERT INTO orders VALUES (?,?,'O',?,?,?,?,0,?)",
                                (key, ck, total, p[2], p[3], p[4], NEW_O_COMMENT))
                    cur.execute("UPDATE customer SET c_acctbal=c_acctbal-? WHERE c_custkey=?", (total, ck))
                    r = f"NO|{key}|{money(total)}"
            elif t == "PAY":
                ck = int(p[1])
                cur.execute("UPDATE customer SET c_acctbal=c_acctbal+? WHERE c_custkey=?", (cents(p[2]), ck))
                if cur.rowcount == 0:
                    r = "NOCUST"
                else:
                    r = "PAY|" + money(cur.execute("SELECT c_acctbal FROM customer WHERE c_custkey=?", (ck,)).fetchone()[0])
            elif t == "OS":
                ok = int(p[1])
                o = cur.execute("SELECT o_custkey,o_orderstatus,o_totalprice,o_orderdate FROM orders WHERE o_orderkey=?",
                                (ok,)).fetchone()
                if o is None:
                    r = "NOTFOUND"
                else:
                    n, q, sd = cur.execute("SELECT count(*), coalesce(sum(l_quantity),0), max(l_shipdate) FROM lineitem "
                                           "WHERE l_orderkey=?", (ok,)).fetchone()
                    r = f"OS|{o[0]}|{o[1]}|{money(o[2])}|{o[3]}|{n}|{money(q)}|{sd or ''}"
            elif t == "SHIP":
                ok = int(p[1])
                if cur.execute("SELECT 1 FROM orders WHERE o_orderkey=?", (ok,)).fetchone() is None:
                    r = "NOTFOUND"
                else:
                    cur.execute("UPDATE lineitem SET l_linestatus='F', l_shipdate=? WHERE l_orderkey=? AND l_linestatus='O'",
                                (p[2], ok))
                    n = cur.rowcount
                    cur.execute("UPDATE orders SET o_orderstatus='F' WHERE o_orderkey=?", (ok,))
                    r = f"SHIP|{n}"
            elif t == "DEL":
                ok = int(p[1])
                o = cur.execute("SELECT o_custkey, o_totalprice FROM orders WHERE o_orderkey=?", (ok,)).fetchone()
                if o is None:
                    r = "NOTFOUND"
                else:
                    cur.execute("DELETE FROM lineitem WHERE l_orderkey=?", (ok,))
                    n = cur.rowcount
                    cur.execute("DELETE FROM orders WHERE o_orderkey=?", (ok,))
                    cur.execute("UPDATE customer SET c_acctbal=c_acctbal+? WHERE c_custkey=?", (o[1], o[0]))
                    r = f"DEL|{n}"
            elif t == "CO":
                ks = [str(k) for (k,) in cur.execute("SELECT o_orderkey FROM orders WHERE o_custkey=? "
                                                     "ORDER BY o_orderdate DESC, o_orderkey DESC LIMIT ?",
                                                     (int(p[1]), int(p[2])))]
                r = f"CO|{len(ks)}|{','.join(ks)}"
            else:
                raise SystemExit(f"bad stream line {i + 1}: {ln!r}")
            if track and r.startswith(("NO|", "PAY|", "SHIP|", "DEL|")):
                cur.execute("UPDATE seq SET last_line=?", (i + 1,))
            cur.execute("COMMIT")
            out.append(r)
            if len(out) >= 10000:
                w("\n".join(out) + "\n"); out.clear()
    if out:
        w("\n".join(out) + "\n")
    con.close()


def dump(db):
    con = connect(db)
    w = sys.stdout.write
    for t, order in (("customer", "c_custkey"), ("orders", "o_orderkey"), ("lineitem", "l_orderkey, l_linenumber")):
        w(f"# {t}\n")
        m = MONEY[t]
        buf = []
        for row in con.execute(f"SELECT * FROM {t} ORDER BY {order}"):
            buf.append("|".join(money(v) if i in m else str(v) for i, v in enumerate(row)))
            if len(buf) >= 100000:
                w("\n".join(buf) + "\n"); buf.clear()
        if buf:
            w("\n".join(buf) + "\n")
    con.close()


if __name__ == "__main__":
    cmd = sys.argv[1]
    if cmd == "load": load(sys.argv[2], sys.argv[3])
    elif cmd == "run": run(sys.argv[2], sys.argv[3], int(sys.argv[4]) if len(sys.argv) > 4 else None)
    elif cmd == "dump": dump(sys.argv[2])
    else: raise SystemExit(__doc__)
