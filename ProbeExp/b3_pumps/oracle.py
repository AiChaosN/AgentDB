#!/usr/bin/env python3
"""B3 reference answers from DuckDB.   oracle.py <uN> <dataset_dir>   (prints canonical rows; column types on stderr)"""
import duckdb, json, os, sys
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "..", "pilot", "bench"))
from oracle import fmt  # noqa: E402

def expected(q, dataset):
    dataset = os.path.abspath(dataset)
    cache = os.path.join(HERE, "expected", f"{os.path.basename(dataset)}_{q}.json")
    if os.path.exists(cache):
        d = json.load(open(cache)); return d["types"], d["rows"]
    con = duckdb.connect(os.path.join(dataset, "pumps.duckdb"), read_only=True); con.execute("SET threads=4")
    rel = con.sql(open(os.path.join(HERE, "queries", f"{q}.sql")).read())
    types = [str(t) for t in rel.types]; rows = [[fmt(v) for v in r] for r in rel.fetchall()]
    os.makedirs(os.path.dirname(cache), exist_ok=True)
    json.dump({"types": types, "rows": rows}, open(cache, "w"))
    return types, rows

if __name__ == "__main__":
    types, rows = expected(sys.argv[1], sys.argv[2])
    sys.stderr.write("# column types: " + " | ".join(types) + "\n")
    for r in rows: print("|".join(r))
