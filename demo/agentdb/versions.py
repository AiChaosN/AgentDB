"""Versions of a dataset. Version 0 is the store the storage agent built and the reference database holding the same
rows; both are experiment inputs and are never modified. A change batch builds version n+1 from copies under
VAR/versions/<dataset>/v<n+1>/: the agent-written incremental program `apply` changes the copy of the store (and
rewrites its catalog, facts included), the same batch files are applied to the copy of the DuckDB database in one
transaction, and then both are switched together. A query takes one snapshot (store directory + reference database)
when it starts and keeps it to the end, so a query that arrives while a version is being built is answered from the
old version. Cached programs are not recompiled: they read the facts of the store they open."""
import json, os, shutil, subprocess, threading, time
import duckdb
from . import config as cfg
from .agents import timeline

COPY_OPT = "(FORMAT csv, DELIMITER '|', HEADER false, QUOTE '', ESCAPE '')"          # the .tbl format of pilot/DATA.md
SPREAD = "spread.l_shipdate-o_orderdate"       # the recorded fact the prepared batch `late_shipment` breaks
BATCHES = {
    "routine": {"label": "Routine batch", "doc": "{n} new orders with their line items (copies of existing orders under new keys) and {n} "
                "deleted orders. No recorded fact is expected to change, only statistics."},
    "late_shipment": {"label": "Late shipment", "doc": "One new order of a BUILDING customer, dated {date}, whose {items} line items ship "
                      "{days} days later. The store records that line items ship 1 to {hi} days after the order: this batch breaks that fact."},
    "remove_late": {"label": "Delete the late orders", "doc": "Deletes every order with a line item shipped more than {hi} days after "
                    "the order. The loader's facts are exact, so the recorded spread tightens again."}}


class Versions:
    def __init__(self, reference):
        self.reference, self.lock, self.busy = reference, threading.Lock(), None
        self.root = os.path.join(cfg.VAR, "versions")
        self.state, self.base_entries = {}, {}             # dataset -> {"current": n, "versions": {n: record}}
        self.job = {"phase": "idle", "steps": [], "error": None}
        self.recheck = lambda dataset: []                  # set by the runtime: run the cached programs, compare with the reference
        self.served = lambda dataset, t0, t1: 0            # set by the runtime: queries answered on a dataset between two times
        for dataset in cfg.MAINT["datasets"]:
            path = os.path.join(self.root, dataset, "versions.json")
            if dataset not in cfg.DATASETS or not os.path.exists(path): continue
            try:
                st = json.load(open(path))
                vs = {int(k): v for k, v in st["versions"].items() if os.path.isdir(v["store_dir"]) and os.path.isfile(v["reference_db"])}
                if vs: self.state[dataset] = {"current": st["current"] if st["current"] in vs else 0, "versions": vs}
            except (OSError, ValueError, KeyError):
                pass                                        # unreadable state: serve version 0

    # ---- what a query uses -------------------------------------------------------------------------------------
    def current(self, dataset):
        """The snapshot a query (or a validation) runs on: {version, store_dir, reference_db}."""
        st, d = self.state.get(dataset), cfg.DATASETS[dataset]
        v = st["versions"].get(st["current"]) if st and st["current"] else None
        return {"version": v["version"], "store_dir": v["store_dir"], "reference_db": v["reference_db"]} if v else \
            {"version": 0, "store_dir": d["store_dir"], "reference_db": d["reference_db"]}

    def _save(self, dataset):
        st = self.state.get(dataset)
        path = os.path.join(self.root, dataset, "versions.json")
        if not st:
            if os.path.exists(path): os.remove(path)
            return
        os.makedirs(os.path.dirname(path), exist_ok=True)
        json.dump({"current": st["current"], "versions": {str(k): v for k, v in st["versions"].items()}}, open(path + ".tmp", "w"), indent=1)
        os.replace(path + ".tmp", path)

    def _base(self, dataset):
        if dataset not in self.base_entries: self.base_entries[dataset] = cfg.catalog_entries(cfg.DATASETS[dataset]["store_dir"])
        return self.base_entries[dataset]

    def _base_hi(self, dataset):
        v = self._base(dataset).get(("fact", "lineitem", SPREAD))
        return int(v.split(",")[1]) if v else None

    def status(self):
        out = {"busy": self.busy, "job": dict(self.job, steps=list(self.job["steps"])), "datasets": {}, "sync": cfg.MAINT["sync"],
               "apply_program": cfg.MAINT["apply"], "apply_written": timeline(cfg.MAINT["generation_log"]).get("final")}
        for dataset in cfg.MAINT["datasets"]:
            if dataset not in cfg.DATASETS: continue
            ok, why = cfg.dataset_status(dataset)
            ok = ok and os.access(cfg.MAINT["apply"], os.X_OK)
            st, hi, M = self.state.get(dataset) or {"current": 0, "versions": {}}, None, cfg.MAINT
            try: hi = self._base_hi(dataset) if ok else None
            except OSError as e: ok, why = False, str(e)
            fmt = {"n": f"{M['routine_orders']:,}", "date": M["late_order_date"], "items": M["late_items"], "days": M["late_days"], "hi": hi}
            out["datasets"][dataset] = {
                "available": ok, "why": why or ("" if ok else "the incremental program is missing"), "current": st["current"],
                "versions": [st["versions"][k] for k in sorted(st["versions"])],
                "batches": [{"id": k, "label": b["label"], "doc": b["doc"].format(**fmt)} for k, b in BATCHES.items() if hi is not None or k == "routine"]}
        return out

    # ---- build a version ---------------------------------------------------------------------------------------
    def apply(self, dataset, kind):
        if dataset not in cfg.MAINT["datasets"] or dataset not in cfg.DATASETS:
            raise ValueError(f"batches can be applied to {', '.join(cfg.MAINT['datasets'])} only")
        if kind not in BATCHES: raise ValueError(f"unknown batch {kind!r}: one of {', '.join(BATCHES)}")
        ok, why = cfg.dataset_status(dataset)
        if not ok: raise ValueError(f"dataset {dataset} is unavailable: {why}")
        if not os.access(cfg.MAINT["apply"], os.X_OK): raise ValueError(f"the incremental program {cfg.MAINT['apply']} is missing")
        with self.lock:
            if self.busy: raise ValueError(f"'{self.busy}' is still running")
            self.busy = f"{kind} on {dataset}"
        cur = self.current(dataset)
        st = self.state.get(dataset) or {"current": 0, "versions": {}}
        n = max([0, *st["versions"]]) + 1
        job = self.job = {"phase": "starting", "dataset": dataset, "kind": kind, "label": BATCHES[kind]["label"], "from_version": cur["version"],
                          "to_version": n, "steps": [], "error": None, "started": time.time(), "finished": None, "switched": None}
        def run():
            vdir = os.path.join(self.root, dataset, f"v{n}")
            try:
                self._build(dataset, kind, cur, n, vdir, job)
                job["phase"] = "done"
            except Exception as e:                 # nothing was switched: the old version keeps answering
                if job["switched"] is None:
                    shutil.rmtree(vdir, ignore_errors=True)
                    job.update(phase="error", error=f"{e}"[:600])
                else: job.update(phase="done", error=f"after the switch: {e}"[:600])
            finally:
                job["finished"] = time.time(); self.busy = None
        threading.Thread(target=run, daemon=True).start()
        return self.status()

    def _step(self, job, name, fn):
        job["phase"], t0 = name, time.perf_counter()
        out = fn()
        job["steps"].append({"name": name, "seconds": round(time.perf_counter() - t0, 3)})
        return out

    def _make_batch(self, con, dataset, kind, n, bdir):
        """Write <bdir>/orders.ins.tbl, lineitem.ins.tbl, orders.del.keys (the interface of maint_task.md) -> description."""
        M, hi = cfg.MAINT, self._base_hi(dataset)
        mx = con.execute("SELECT max(o_orderkey) FROM orders").fetchone()[0]
        con.execute("CREATE TEMP TABLE new_orders AS SELECT * FROM orders LIMIT 0")
        con.execute("CREATE TEMP TABLE new_lineitem AS SELECT * FROM lineitem LIMIT 0")
        con.execute("CREATE TEMP TABLE del_keys (k BIGINT)")
        info = {"kind": kind, "label": BATCHES[kind]["label"], "note": "", "witness": None}
        if kind == "routine":
            k = M["routine_orders"]
            con.execute(f"CREATE TEMP TABLE src AS SELECT o_orderkey AS k, {mx} + row_number() OVER (ORDER BY o_orderkey) AS nk "
                        f"FROM (SELECT o_orderkey FROM orders USING SAMPLE reservoir({k} ROWS) REPEATABLE ({n}))")
            con.execute("INSERT INTO new_orders SELECT o.* REPLACE (s.nk AS o_orderkey) FROM orders o JOIN src s ON o.o_orderkey = s.k")
            con.execute("INSERT INTO new_lineitem SELECT l.* REPLACE (s.nk AS l_orderkey) FROM lineitem l JOIN src s ON l.l_orderkey = s.k")
            con.execute(f"INSERT INTO del_keys SELECT o_orderkey FROM (SELECT o_orderkey FROM orders WHERE o_orderkey NOT IN (SELECT k FROM src) "
                        f"USING SAMPLE reservoir({k} ROWS) REPEATABLE ({n + 1000}))")
            info["note"] = "New orders copy existing ones under new keys, so every value stays inside the recorded ranges."
        elif kind == "late_shipment":
            if hi is None: raise ValueError(f"the store records no fact {SPREAD}")
            items, days, date = M["late_items"], M["late_days"], M["late_order_date"]
            src = con.execute(f"SELECT l_orderkey FROM lineitem GROUP BY l_orderkey HAVING count(*) >= {items} ORDER BY l_orderkey LIMIT 1").fetchone()[0]
            cust = con.execute("SELECT min(c_custkey) FROM customer WHERE c_mktsegment = 'BUILDING'").fetchone()[0]
            con.execute(f"""INSERT INTO new_lineitem SELECT * REPLACE ({mx + 1} AS l_orderkey, (SELECT max(l_extendedprice) FROM lineitem) AS l_extendedprice,
                0 AS l_discount, 0 AS l_tax, 'N' AS l_returnflag, 'O' AS l_linestatus, DATE '{date}' + {days} AS l_shipdate, DATE '{date}' + 60 AS l_commitdate,
                DATE '{date}' + {days + 10} AS l_receiptdate, 'late shipment (demo batch)' AS l_comment) FROM lineitem WHERE l_orderkey = {src} AND l_linenumber <= {items}""")
            con.execute(f"""INSERT INTO new_orders SELECT * REPLACE ({mx + 1} AS o_orderkey, {cust} AS o_custkey, 'O' AS o_orderstatus,
                (SELECT sum(l_extendedprice) FROM new_lineitem) AS o_totalprice, DATE '{date}' AS o_orderdate,
                'ships {days} days after the order (demo batch)' AS o_comment) FROM orders WHERE o_orderkey = {src}""")
            info["witness"] = {"orderkey": mx + 1, "order_date": date, "days": days, "recorded_hi": hi}
            info["note"] = (f"Order {mx + 1:,} is dated {date} and its line items ship {days} days later. A program that kept using the old "
                            f"fact (at most {hi} days) would skip this order for ship dates more than {hi} days after {date}.")
        else:
            if hi is None: raise ValueError(f"the store records no fact {SPREAD}")
            con.execute(f"INSERT INTO del_keys SELECT DISTINCT o_orderkey FROM orders JOIN lineitem ON l_orderkey = o_orderkey WHERE l_shipdate - o_orderdate > {hi}")
            if not con.execute("SELECT count(*) FROM del_keys").fetchone()[0]:
                raise ValueError(f"no order has a line item shipped more than {hi} days after the order: apply the late-shipment batch first")
        con.execute(f"COPY (SELECT * FROM new_orders ORDER BY o_orderkey) TO '{bdir}/orders.ins.tbl' {COPY_OPT}")
        con.execute(f"COPY (SELECT * FROM new_lineitem ORDER BY l_orderkey, l_linenumber) TO '{bdir}/lineitem.ins.tbl' {COPY_OPT}")
        con.execute(f"COPY (SELECT k FROM del_keys ORDER BY k) TO '{bdir}/orders.del.keys' {COPY_OPT}")
        for f in ("orders.ins.tbl", "lineitem.ins.tbl", "orders.del.keys"):
            if not os.path.exists(f"{bdir}/{f}"): open(f"{bdir}/{f}", "w").close()
        a, b, c = con.execute("SELECT (SELECT count(*) FROM new_orders), (SELECT count(*) FROM new_lineitem), (SELECT count(*) FROM del_keys)").fetchone()
        for t in ("new_orders", "new_lineitem", "del_keys"): con.execute(f"DROP TABLE {t}")   # from here on only the files count
        return dict(info, inserted_orders=a, inserted_lineitems=b, deleted_orders=c)

    @staticmethod
    def _apply_reference(con, bdir):
        """The reference takes the batch from the same files the store's program reads, in one transaction."""
        con.execute("CREATE TEMP TABLE dk (k BIGINT)")
        if os.path.getsize(f"{bdir}/orders.del.keys"): con.execute(f"COPY dk FROM '{bdir}/orders.del.keys' {COPY_OPT}")
        con.execute("BEGIN TRANSACTION")
        con.execute("DELETE FROM lineitem WHERE l_orderkey IN (SELECT k FROM dk)")
        con.execute("DELETE FROM orders WHERE o_orderkey IN (SELECT k FROM dk)")
        if os.path.getsize(f"{bdir}/orders.ins.tbl"): con.execute(f"COPY orders FROM '{bdir}/orders.ins.tbl' {COPY_OPT}")
        if os.path.getsize(f"{bdir}/lineitem.ins.tbl"): con.execute(f"COPY lineitem FROM '{bdir}/lineitem.ins.tbl' {COPY_OPT}")
        con.execute("COMMIT")
        rows = con.execute("SELECT (SELECT count(*) FROM orders), (SELECT count(*) FROM lineitem)").fetchone()
        con.execute("CHECKPOINT")
        return {"orders": rows[0], "lineitem": rows[1]}

    def _build(self, dataset, kind, cur, n, vdir, job):
        db, store, bdir = os.path.join(vdir, "reference.duckdb"), os.path.join(vdir, "store"), os.path.join(vdir, "batch")
        shutil.rmtree(vdir, ignore_errors=True); os.makedirs(bdir)
        self._step(job, f"copy the reference database of version {cur['version']}", lambda: shutil.copyfile(cur["reference_db"], db))
        con = duckdb.connect(db)                           # the writable copy: a database of its own, not the one that answers
        try:
            con.execute(f"SET threads={max(1, min(8, cfg.THREADS))}")
            batch = self._step(job, "write the batch files", lambda: self._make_batch(con, dataset, kind, n, bdir))
            ref_rows = self._step(job, "reference: apply the batch files in one transaction", lambda: self._apply_reference(con, bdir))
        finally:
            con.close()
        self._step(job, f"copy the store of version {cur['version']}", lambda: shutil.copytree(cur["store_dir"], store))
        def run_apply():
            env = dict(os.environ) if cfg.MAINT["sync"] else dict(os.environ, ADB_NOSYNC="1")
            p = subprocess.run([cfg.MAINT["apply"], store, bdir, str(cfg.THREADS)], capture_output=True, text=True, errors="replace", env=env, timeout=900)
            if p.returncode != 0: raise RuntimeError(f"apply exited with {p.returncode}: {(p.stderr or p.stdout).strip()[-300:]}")
            return (p.stdout.strip().splitlines() or [""])[-1][:300]
        apply_out = self._step(job, "store: the agent-written program applies the batch files" + ("" if cfg.MAINT["sync"] else " (no fsync)"), run_apply)
        def diff():
            a, b = cfg.catalog_entries(cur["store_dir"]), cfg.catalog_entries(store)
            return [{"kind": k[0], "table": k[1], "name": k[2], "before": a.get(k), "after": b.get(k)} for k in list(a) + [k for k in b if k not in a] if a.get(k) != b.get(k)], b
        changes, entries = self._step(job, "compare the catalogs of both versions", diff)
        store_rows = {t: int(entries.get(("stat", t, "rows"), -1)) for t in ("orders", "lineitem")}
        if store_rows != ref_rows: raise RuntimeError(f"row counts differ after the batch: store {store_rows}, reference {ref_rows}")
        rec = {"version": n, "parent": cur["version"], "store_dir": store, "reference_db": db, "created": time.time(), "batch": batch,
               "apply_output": apply_out, "rows": ref_rows, "changes": changes, "facts_changed": sum(c["kind"] == "fact" for c in changes),
               "stats_changed": sum(c["kind"] == "stat" for c in changes), "steps": job["steps"], "checks": [], "served_during_build": 0,
               "sync": cfg.MAINT["sync"]}
        with self.lock:                                    # the switch: from here on a new query sees version n in both
            st = self.state.setdefault(dataset, {"current": 0, "versions": {}})
            st["versions"][n] = rec; st["current"] = n
            job["switched"] = time.time()
            self._save(dataset)
        job["steps"].append({"name": f"switch store and reference together to version {n}", "seconds": 0.0})
        rec["served_during_build"] = self.served(dataset, job["started"], job["switched"])
        rec["checks"] = self._step(job, "cached programs answer on the new version, compared with the reference", lambda: self.recheck(dataset))
        self._prune(dataset)
        self._save(dataset)

    def _drop(self, rec):
        self.reference.close(rec["reference_db"])
        shutil.rmtree(os.path.dirname(rec["store_dir"]), ignore_errors=True)

    def _prune(self, dataset):
        """Keep the current version and the ones just before it (queries still running hold their snapshot)."""
        st = self.state[dataset]
        for k in sorted(st["versions"])[:-cfg.MAINT["keep"]]:
            if k != st["current"]: self._drop(st["versions"].pop(k))

    def reset(self, dataset):
        """Back to version 0 (the experiment store and its reference); the copies are deleted."""
        with self.lock:
            if self.busy: raise ValueError(f"'{self.busy}' is still running")
            st = self.state.pop(dataset, None)
            self._save(dataset)
        for rec in (st or {"versions": {}})["versions"].values(): self._drop(rec)
        shutil.rmtree(os.path.join(self.root, dataset), ignore_errors=True)
        self.job = {"phase": "idle", "steps": [], "error": None}
        return self.status()
