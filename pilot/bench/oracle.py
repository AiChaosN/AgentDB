#!/usr/bin/env python3
"""Reference answers from DuckDB (native storage).
   oracle.py <qNN> <dataset_dir>     prints the expected result in the canonical output format
Canonical format: one row per line, fields joined by '|', no header."""
import duckdb, json, os, sys
from decimal import Decimal
import datetime

HERE = os.path.dirname(os.path.abspath(__file__))

def fmt(v):
    if isinstance(v, float): return repr(v)
    if isinstance(v, (datetime.date, datetime.datetime)): return v.isoformat()
    return str(v)

def expected(q, dataset):
    """Returns (types, rows) where rows are lists of canonical strings."""
    dataset = os.path.abspath(dataset)
    cache = os.path.join(HERE, "..", "results", "expected", f"{os.path.basename(dataset)}_{q}.json")
    if os.path.exists(cache):
        d = json.load(open(cache)); return d["types"], d["rows"]
    con = duckdb.connect(os.path.join(dataset, "tpch.duckdb"), read_only=True)
    con.execute("SET threads=4")
    sql = open(os.path.join(HERE, "..", "queries", f"{q}.sql")).read()
    rel = con.sql(sql)
    types = [str(t) for t in rel.types]
    rows = [[fmt(v) for v in r] for r in rel.fetchall()]
    os.makedirs(os.path.dirname(cache), exist_ok=True)
    tmp = cache + f".{os.getpid()}.tmp"
    json.dump({"types": types, "rows": rows}, open(tmp, "w")); os.replace(tmp, cache)
    return types, rows

if __name__ == "__main__":
    types, rows = expected(sys.argv[1], sys.argv[2])
    sys.stderr.write("# column types: " + " | ".join(types) + "\n")
    for r in rows: print("|".join(r))
