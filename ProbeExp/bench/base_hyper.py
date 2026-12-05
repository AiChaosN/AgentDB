#!/usr/bin/env python3
"""Baseline: Hyper (Tableau Hyper API, a query-compiling engine).   .venv/bin/python bench/base_hyper.py sf10 [--reps 5]
Loads the .tbl files of a data set into stores/hyper_<ds>.hyper (once) and times the five TPC-H queries of pilot/queries,
warm, in-process connection, default thread count (all cores). The rows are stored in the result file; check them with
`python3 bench/base_hyper_check.py <ds>` (system Python, which has duckdb and the checker).
Run with the project-local virtualenv (ProbeExp/.venv), which holds the tableauhyperapi package."""
import datetime, json, os, statistics as st, sys, time
from decimal import Decimal
from tableauhyperapi import Connection, CreateMode, HyperProcess, Telemetry

X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
PILOT = os.path.abspath(f"{X}/../pilot")
ds = sys.argv[1]; reps = int(sys.argv[sys.argv.index("--reps") + 1]) if "--reps" in sys.argv else 5
NN = "--notnull" in sys.argv        # declare every column NOT NULL (true for TPC-H; DuckDB's tables are declared that way too)
csv = f"{PILOT}/data/{ds}/csv"; db = f"{X}/stores/hyper_{ds}{'_nn' if NN else ''}.hyper"
DDL = {
 "region": "r_regionkey int, r_name text, r_comment text",
 "nation": "n_nationkey int, n_name text, n_regionkey int, n_comment text",
 "supplier": "s_suppkey bigint, s_name text, s_address text, s_nationkey int, s_phone text, s_acctbal numeric(15,2), s_comment text",
 "customer": "c_custkey bigint, c_name text, c_address text, c_nationkey int, c_phone text, c_acctbal numeric(15,2), c_mktsegment text, c_comment text",
 "part": "p_partkey bigint, p_name text, p_mfgr text, p_brand text, p_type text, p_size int, p_container text, p_retailprice numeric(15,2), p_comment text",
 "partsupp": "ps_partkey bigint, ps_suppkey bigint, ps_availqty bigint, ps_supplycost numeric(15,2), ps_comment text",
 "orders": "o_orderkey bigint, o_custkey bigint, o_orderstatus text, o_totalprice numeric(15,2), o_orderdate date, o_orderpriority text, o_clerk text, o_shippriority int, o_comment text",
 "lineitem": "l_orderkey bigint, l_partkey bigint, l_suppkey bigint, l_linenumber bigint, l_quantity numeric(15,2), l_extendedprice numeric(15,2), l_discount numeric(15,2), l_tax numeric(15,2), l_returnflag text, l_linestatus text, l_shipdate date, l_commitdate date, l_receiptdate date, l_shipinstruct text, l_shipmode text, l_comment text",
}

def fmt(v, typ):
    if v is None: return "None"
    if hasattr(v, "to_date"): v = v.to_date()
    if isinstance(v, (datetime.date, datetime.datetime)): return v.isoformat()
    if isinstance(v, float) and "INT" in typ and v == int(v): return str(int(v))
    if isinstance(v, float): return repr(v)
    return str(v)

import tableauhyperapi
res = {"dataset": ds, "reps": reps, "not_null": NN, "api_version": tableauhyperapi.__version__, "runs": {}}
with HyperProcess(telemetry=Telemetry.DO_NOT_SEND_USAGE_DATA_TO_TABLEAU, parameters={"log_config": ""}) as hyper:
    fresh = not os.path.exists(db)
    with Connection(hyper.endpoint, db, CreateMode.CREATE_IF_NOT_EXISTS) as con:
        if fresh:
            t0 = time.perf_counter()
            for t, cols in DDL.items():
                if NN: cols = ", ".join(c.strip() + " NOT NULL" for c in cols.split(", "))
                con.execute_command(f"CREATE TABLE {t} ({cols})")
                con.execute_command(f"COPY {t} FROM '{csv}/{t}.tbl' WITH (FORMAT => 'csv', DELIMITER => '|', HEADER => false, QUOTE => E'\\x01')")
            res["load_s"] = round(time.perf_counter() - t0, 2); print("loaded in", res["load_s"], "s", flush=True)
        res["file_bytes"] = os.path.getsize(db)
        for q in ["q01", "q06", "q03", "q09", "q18"]:
            sql = open(f"{PILOT}/queries/{q}.sql").read().strip().rstrip(";")
            exp = json.load(open(f"{PILOT}/results/expected/{ds}_{q}.json"))
            con.execute_list_query(sql); ts = []; rows = None
            for _ in range(reps):
                t0 = time.perf_counter(); rows = con.execute_list_query(sql); ts.append(time.perf_counter() - t0)
            got = [[fmt(v, t) for v, t in zip(r, exp["types"])] for r in rows]
            res["runs"][q] = {"times": [round(t, 5) for t in ts], "median_ms": round(st.median(ts) * 1000, 2), "rows": got}
            print(q, res["runs"][q]["median_ms"], "ms", len(got), "rows", flush=True)
json.dump(res, open(f"{X}/results/base_hyper_{ds}{'_nn' if NN else ''}.json", "w"), indent=1)
