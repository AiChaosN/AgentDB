#!/usr/bin/env python3
"""Reference answers for the parameterized templates (DuckDB, prepared statement).
   oracle.py <qNN> <dataset_dir> <param1> [<param2> ...]      dataset_dir contains tpch.duckdb
Canonical output: one row per line, fields joined by '|', SQL NULL printed as NULL. Column types go to stderr."""
import datetime, os, sys
import duckdb
HERE = os.path.dirname(os.path.abspath(__file__))


def fmt(v):
    if v is None: return "NULL"
    if isinstance(v, float): return repr(v)
    if isinstance(v, (datetime.date, datetime.datetime)): return v.isoformat()
    return str(v)


_cons = {}
def expected(q, dataset, params, threads=4):
    db = os.path.join(os.path.abspath(dataset), "tpch.duckdb")
    if db not in _cons:
        _cons[db] = duckdb.connect(db, read_only=True); _cons[db].execute(f"SET threads={threads}")
    con = _cons[db]
    sql = open(os.path.join(HERE, "queries", f"{q}.sql")).read()
    cur = con.execute(sql, list(params))
    types = [str(d[1]) for d in cur.description]
    return types, [[fmt(v) for v in r] for r in cur.fetchall()]


if __name__ == "__main__":
    types, rows = expected(sys.argv[1], sys.argv[2], sys.argv[3:])
    sys.stderr.write("# column types: " + " | ".join(types) + "\n")
    for r in rows: print("|".join(r))
