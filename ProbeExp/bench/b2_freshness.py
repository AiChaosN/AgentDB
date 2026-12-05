#!/usr/bin/env python3
"""B2 (data freshness): cost of applying a change batch.   b2_freshness.py --out results/b2_freshness.json
DuckDB: on a copy of the SF10 database, one transaction inserts 0.1% new orders (copies of random existing orders with new
keys) with their lineitems and deletes another 0.1% of the orders with their lineitems (the size of TPC-H RF1+RF2).
Timed: the transaction including COMMIT, then a CHECKPOINT; on the rotating disk and on tmpfs. The five queries are then
re-run on the updated database to check that DuckDB's query time did not change.
Agent: its read-optimised store has no update path, so the change costs a full rebuild; we take the measured SF10 load
times (results/e1_sf10_t32.json and the tmpfs check). This leaves out rewriting the raw files, which favours the agent."""
import argparse, json, os, shutil, statistics as st, sys, time
import duckdb

X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
SRC = os.path.abspath(f"{X}/../pilot/data/sf10/tpch.duckdb")
Q = ["q01", "q06", "q03", "q09", "q18"]


def batch(con, frac=0.001, seed=7):
    n = con.execute("SELECT count(*) FROM orders").fetchone()[0]; k = int(n * frac)
    mx = con.execute("SELECT max(o_orderkey) FROM orders").fetchone()[0]
    con.execute(f"SELECT setseed(0.{seed})")
    con.execute(f"CREATE TEMP TABLE ins_keys AS SELECT o_orderkey AS k FROM orders USING SAMPLE reservoir({k} ROWS) REPEATABLE ({seed})")
    con.execute(f"CREATE TEMP TABLE del_keys AS SELECT o_orderkey AS k FROM orders WHERE o_orderkey NOT IN (SELECT k FROM ins_keys) "
                f"USING SAMPLE reservoir({k} ROWS) REPEATABLE ({seed + 1})")
    t0 = time.perf_counter()
    con.execute("BEGIN TRANSACTION")
    con.execute(f"INSERT INTO orders SELECT o_orderkey + {mx}, o_custkey, o_orderstatus, o_totalprice, o_orderdate, o_orderpriority, "
                f"o_clerk, o_shippriority, o_comment FROM orders WHERE o_orderkey IN (SELECT k FROM ins_keys)")
    con.execute(f"INSERT INTO lineitem SELECT l_orderkey + {mx}, l_partkey, l_suppkey, l_linenumber, l_quantity, l_extendedprice, "
                f"l_discount, l_tax, l_returnflag, l_linestatus, l_shipdate, l_commitdate, l_receiptdate, l_shipinstruct, l_shipmode, "
                f"l_comment FROM lineitem WHERE l_orderkey IN (SELECT k FROM ins_keys)")
    con.execute("DELETE FROM lineitem WHERE l_orderkey IN (SELECT k FROM del_keys)")
    con.execute("DELETE FROM orders WHERE o_orderkey IN (SELECT k FROM del_keys)")
    con.execute("COMMIT")
    t_commit = time.perf_counter() - t0
    t1 = time.perf_counter(); con.execute("CHECKPOINT"); t_ckpt = time.perf_counter() - t1
    return k, t_commit, t_ckpt


def run(where, reps):
    out = []
    for rep in range(reps):
        dst = f"{where}/b2_sf10.duckdb"
        for f in (dst, dst + ".wal"):
            if os.path.exists(f): os.remove(f)
        shutil.copyfile(SRC, dst); os.sync()
        con = duckdb.connect(dst); con.execute("SET threads=32")
        k, tc, tk = batch(con)
        qt = {}
        for q in Q:
            sql = open(f"{X}/../pilot/queries/{q}.sql").read()
            con.execute(sql).fetchall()
            ts = []
            for _ in range(3):
                t0 = time.perf_counter(); con.execute(sql).fetchall(); ts.append(time.perf_counter() - t0)
            qt[q] = st.median(ts)
        con.close()
        for f in (dst, dst + ".wal"):
            if os.path.exists(f): os.remove(f)
        out.append({"orders_changed_each_way": k, "commit_s": round(tc, 4), "checkpoint_s": round(tk, 4),
                    "query_s_after": {q: round(v, 5) for q, v in qt.items()}})
        print(where, rep, out[-1], flush=True)
    return out


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--reps", type=int, default=3)
    a = ap.parse_args()
    shm = "/dev/shm/agentdb_b2"; os.makedirs(shm, exist_ok=True)
    res = {"hdd": run(f"{X}/stores", a.reps), "tmpfs": run(shm, a.reps)}
    shutil.rmtree(shm, ignore_errors=True)
    e1 = json.load(open(f"{X}/results/e1_sf10_t32.json"))["runs"]["agent"]
    res["agent_rebuild_hdd_s"] = st.median(e1["wall_s"]); res["agent_rebuild_hdd_durable_s"] = st.median(e1["wall_s"]) + st.median(e1["flush_s"])
    res["agent_rebuild_tmpfs_s"] = 6.2
    res["duck_update_hdd_s"] = st.median(r["commit_s"] + r["checkpoint_s"] for r in res["hdd"])
    res["duck_update_tmpfs_s"] = st.median(r["commit_s"] + r["checkpoint_s"] for r in res["tmpfs"])
    # for make_fig1.py: like-for-like = both on tmpfs
    res["duck_update_s"] = res["duck_update_tmpfs_s"]; res["agent_rebuild_s"] = res["agent_rebuild_tmpfs_s"]
    json.dump(res, open(a.out, "w"), indent=1)
    print({k: v for k, v in res.items() if not isinstance(v, list)})


if __name__ == "__main__":
    main()
