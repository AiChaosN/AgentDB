#!/usr/bin/env python3
"""Check the answers stored by base_hyper.py against the DuckDB reference.   base_hyper_check.py <ds>"""
import json, os, sys
X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
sys.path.insert(0, os.path.abspath(f"{X}/../pilot/bench"))
from oracle import expected
from check import compare
ds = sys.argv[1]; f = f"{X}/results/base_hyper_{ds}.json"; r = json.load(open(f))
for q, x in r["runs"].items():
    types, exp = expected(q, os.path.abspath(f"{X}/../pilot/data/{ds}"))
    x["verdict"], x["why"] = compare(types, exp, x.pop("rows")) if "rows" in x else (x.get("verdict"), x.get("why"))
    print(q, x["median_ms"], "ms", x["verdict"], x["why"][:100])
json.dump(r, open(f, "w"), indent=1)
