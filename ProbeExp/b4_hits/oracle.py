#!/usr/bin/env python3
"""B4 reference answers (DuckDB).   oracle.py <hN> <dataset_dir> [<param> ...]      dataset_dir contains hits.duckdb
Canonical output: one row per line, fields separated by TAB; in string fields backslash, TAB and newline are written
\\\\ , \\t , \\n (the escaping of the raw files); SQL NULL is NULL. Bytes are written as they are (not re-encoded)."""
import datetime, os, sys
import duckdb
HERE = os.path.dirname(os.path.abspath(__file__))

def fmt(v):
    if v is None: return b"NULL"
    if isinstance(v, (bytes, bytearray)): return bytes(v).replace(b"\\", b"\\\\").replace(b"\t", b"\\t").replace(b"\n", b"\\n")
    if isinstance(v, float): return repr(v).encode()
    if isinstance(v, (datetime.date, datetime.datetime)): return v.isoformat(sep=" ").encode() if isinstance(v, datetime.datetime) else v.isoformat().encode()
    return str(v).encode()

_cons = {}
def expected(q, dataset, params, threads=4):
    db = os.path.join(os.path.abspath(dataset), "hits.duckdb")
    if db not in _cons:
        _cons[db] = duckdb.connect(db, read_only=True); _cons[db].execute(f"SET threads={threads}")
    con = _cons[db]
    sql = open(os.path.join(HERE, "queries", f"{q}.sql")).read()
    desc = con.execute(sql, list(params)).description
    types = [str(d[1]) for d in desc]
    # strings may be invalid UTF-8: fetch them as BLOB so that the bytes survive
    cols = ", ".join(f'encode("{d[0]}") AS "{d[0]}"' if str(d[1]) in ("VARCHAR", "STRING") else f'"{d[0]}"' for d in desc)
    body = sql.strip().rstrip(";")
    rows = con.execute(f"SELECT {cols} FROM ({body}) AS t", list(params)).fetchall()
    return types, [[fmt(v) for v in r] for r in rows]

if __name__ == "__main__":
    types, rows = expected(sys.argv[1], sys.argv[2], sys.argv[3:])
    sys.stderr.write("# column types: " + " | ".join(types) + "\n")
    for r in rows: sys.stdout.buffer.write(b"\t".join(r) + b"\n")
