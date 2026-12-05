"""The crash demonstrations: run a transaction stream on the agent-written engine and either SIGKILL it when asked or
cut its power (simulated: only what was synced, plus a random part of what was not, reaches the disk); let the engine
recover and compare its state with SQLite after the same number of stream lines. Also a throughput race."""
import hashlib, itertools, json, os, random, shutil, signal, subprocess, sys, tempfile, threading, time
from . import config as cfg

WRITES = (b"NO|", b"PAY|", b"SHIP|", b"DEL|")  # result prefixes of successful state-changing transactions
# power cut: what reaches the disk of everything the engine had written but not yet synced when the power failed
SURVIVE = {"random": "a random part of the unsynced data pages and of the last log record",
           "synced_only": "nothing that was not synced",
           "torn": "half of the unsynced data pages and only the last sector of the last log record",
           "all": "every unsynced data page and the whole last log record"}


def _sha_of(cmd):
    """sha256 of a command's standard output (the dumps are about 1 GB of text)."""
    p, h = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL), hashlib.sha256()
    for chunk in iter(lambda: p.stdout.read(1 << 22), b""): h.update(chunk)
    if p.wait() != 0: raise RuntimeError(f"{' '.join(cmd[:2])} exited with {p.returncode}")
    return h.hexdigest()


class TxnDemo:
    def __init__(self, scratch=None):
        self.scratch = scratch or cfg.SCRATCH or os.path.join("/dev/shm" if os.path.isdir("/dev/shm") else tempfile.gettempdir(), f"agentdb_demo_{os.getpid()}")
        self.dir = cfg.TXN_DIR or os.path.join(cfg.VAR, "txn")              # stream and pristine databases (built once)
        self.work = os.path.join(cfg.VAR, "txn_work")                       # copies that the runs modify
        self.stream, self.agent0, self.sqlite0 = (os.path.join(self.dir, x) for x in ("stream.txt", "agent_pristine", "sqlite_pristine.db"))
        self.lock, self.busy, self.proc, self.t_run = threading.Lock(), None, None, 0.0
        self.s = {"phase": "idle", "prepared": None, "steps": [], "run": None, "result": None, "race": None, "error": None, "powercut": None}
        if os.path.exists(os.path.join(self.dir, "prepared.json")): self.s["prepared"] = json.load(open(os.path.join(self.dir, "prepared.json")))

    def _spawn(self, name, fn):
        with self.lock:
            if self.busy: raise ValueError(f"'{self.busy}' is still running")
            self.busy = name
        def run():
            try: fn()
            except Exception as e: self.s.update(phase="error", error=f"{name}: {e}"[:500])
            finally: self.busy = None
        self.s.update(steps=[], error=None)
        threading.Thread(target=run, daemon=True).start()
        return self.status()

    def _step(self, name, fn):
        self.s["phase"], t0 = name, time.perf_counter()
        out = fn()
        self.s["steps"].append({"name": name, "seconds": round(time.perf_counter() - t0, 3)})
        return out

    def _fresh(self, kind):
        """A fresh copy of a pristine database in the work directory -> its path."""
        os.makedirs(self.work, exist_ok=True)
        dst = os.path.join(self.work, "agent_db" if kind == "agent" else "sqlite.db")
        shutil.rmtree(dst, ignore_errors=True)
        for ext in ("", "-wal", "-shm"):
            if os.path.isfile(dst + ext): os.remove(dst + ext)
        shutil.copytree(self.agent0, dst) if kind == "agent" else shutil.copyfile(self.sqlite0, dst)
        return dst

    def status(self):
        out, p = dict(self.s, busy=self.busy), self.proc
        if p is not None and self.s["run"]:
            out["run"] = dict(self.s["run"], alive=p.poll() is None,
                              elapsed_s=round(self.s["run"].get("seconds") or time.perf_counter() - self.t_run, 3))
        return out

    # ---- prepare (once) ---------------------------------------------------------------------------------------
    def prepare(self):
        def run():
            if self.s["prepared"]: self.s["phase"] = "idle"; return
            T = cfg.TXN
            os.makedirs(self.dir, exist_ok=True)
            def gen():
                with open(self.stream + ".tmp", "wb") as f:
                    subprocess.run([sys.executable, T["gen_stream"], T["csv_dir"], str(T["lines"]), str(T["seed"])], stdout=f, check=True)
                os.replace(self.stream + ".tmp", self.stream)
            self._step(f"generate a stream of {T['lines']:,} transactions", gen)
            shutil.rmtree(self.agent0, ignore_errors=True)
            self._step("agent engine: txn load", lambda: subprocess.run([T["agent"], "load", T["csv_dir"], self.agent0], check=True, stdout=subprocess.DEVNULL))
            if os.path.exists(self.sqlite0): os.remove(self.sqlite0)
            self._step("SQLite: sqlite_txn load", lambda: subprocess.run([T["sqlite"], "load", T["csv_dir"], self.sqlite0], check=True, stdout=subprocess.DEVNULL))
            prepared = {"lines": T["lines"], "seed": T["seed"], "ts": time.time(), "steps": list(self.s["steps"])}
            json.dump(prepared, open(os.path.join(self.dir, "prepared.json"), "w"))
            self.s.update(prepared=prepared, phase="idle")
        return self._spawn("prepare", run)

    def _need_prepared(self):
        if not self.s["prepared"]: raise ValueError("not prepared yet: run prepare first")
        return self.s["prepared"]["lines"]

    # ---- start / kill -----------------------------------------------------------------------------------------
    def start(self, kill_after_ms=None, kill_after_lines=None, fsync=False):
        """Run the stream on a fresh copy. Optional automatic kill: `kill_after_ms` after the process started, or as soon
        as `kill_after_lines` result lines are printed (the whole stream takes a fraction of a second)."""
        lines = self._need_prepared()
        if self.proc is not None and self.proc.poll() is None: raise ValueError("a run is in progress: kill it first")
        self.proc = None                       # a stream that ended by itself is simply replaced
        def run():
            self.s.update(result=None, run=None)
            db = self._step("copy the pristine agent database", lambda: self._fresh("agent"))
            res = os.path.join(self.work, "results.txt")
            out = open(res, "wb")
            info = {"started": time.time(), "fsync": bool(fsync), "lines": lines, "printed": 0,
                    "kill_after_ms": kill_after_ms, "kill_after_lines": kill_after_lines}
            self.t_run = time.perf_counter()
            p = subprocess.Popen([cfg.TXN["agent"], "run", db, self.stream] + (["--fsync"] if fsync else []), stdout=out, stderr=subprocess.DEVNULL)
            self.s.update(run=info, phase="running"); self.proc = p
            def watch():                       # count printed result lines, fire the automatic kill, note a normal end
                with open(res, "rb") as f:
                    while p.poll() is None:
                        info["printed"] += f.read().count(b"\n")
                        if (kill_after_lines and info["printed"] >= kill_after_lines) or \
                           (kill_after_ms is not None and time.perf_counter() - self.t_run >= float(kill_after_ms) / 1000):
                            try: self.kill()
                            except ValueError: pass
                            return
                        time.sleep(0.001)
                    info["printed"] += f.read().count(b"\n")
                info.setdefault("seconds", round(time.perf_counter() - self.t_run, 4))
                if self.proc is p and self.s["phase"] == "running": self.s["phase"] = "finished"
            threading.Thread(target=watch, daemon=True).start()
        return self._spawn("start", run)

    def kill(self):
        t0 = time.time()
        while self.busy == "start" and time.time() - t0 < 60: time.sleep(0.0005)         # still copying: kill at launch
        with self.lock:
            p, self.proc = self.proc, None
        if p is None: raise ValueError("no transaction run to kill: start one first")
        killed = p.poll() is None
        if killed: p.send_signal(signal.SIGKILL)
        elapsed = time.perf_counter() - self.t_run
        p.wait()
        run_info = self.s["run"]
        if not killed: time.sleep(0.01); elapsed = run_info.get("seconds", elapsed)     # the stream had already ended
        return self._spawn("recover", lambda: self._recover(killed, elapsed, run_info))

    def _recover(self, killed, elapsed, run_info):
        T, db = cfg.TXN, os.path.join(self.work, "agent_db")
        printed = open(os.path.join(self.work, "results.txt"), "rb").read().split(b"\n")[:-1]        # complete lines only
        acked = max((i + 1 for i, ln in enumerate(printed) if ln.startswith(WRITES)), default=0)
        L = self._step("agent engine: recover, txn info -> L", lambda: int(subprocess.run([T["agent"], "info", db], capture_output=True, check=True).stdout.split()[0]))
        h_agent = self._step("agent engine: txn dump | sha256", lambda: _sha_of([T["agent"], "dump", db]))
        ref = self._step("SQLite: fresh copy of the pristine database", lambda: self._fresh("sqlite"))
        prefix = os.path.join(self.work, "prefix.txt")
        with open(self.stream, "rb") as f, open(prefix, "wb") as g: g.writelines(itertools.islice(f, L))
        self._step(f"SQLite: run stream lines 1..{L:,}", lambda: subprocess.run([T["sqlite"], "run", ref, prefix], check=True, stdout=subprocess.DEVNULL))
        h_sqlite = self._step("SQLite: dump | sha256", lambda: _sha_of([T["sqlite"], "dump", ref]))
        for x in ("agent_db", "sqlite.db", "sqlite.db-wal", "sqlite.db-shm", "prefix.txt"):    # free the disk space
            path = os.path.join(self.work, x)
            shutil.rmtree(path) if os.path.isdir(path) else os.path.exists(path) and os.remove(path)
        self.s.update(phase="done", result={
            "killed": killed, "elapsed_ms": round(elapsed * 1000, 1), "fsync": run_info["fsync"], "lines": run_info["lines"], "L": L,
            "printed_lines": len(printed), "last_acknowledged_write": acked, "no_acknowledged_write_lost": L >= acked,
            "agent_sha256": h_agent, "sqlite_sha256": h_sqlite, "equal": h_agent == h_sqlite, "steps": list(self.s["steps"])})

    # ---- throughput race --------------------------------------------------------------------------------------
    def race(self):
        lines = self._need_prepared()
        if self.proc is not None and self.proc.poll() is None: raise ValueError("a run is in progress: kill it first")
        self.proc = None
        def run():
            self.s["race"], out, T = None, {"lines": lines, "sqlite_mode": "WAL, synchronous=OFF (survives a process crash, like the agent engine's default)"}, cfg.TXN
            for name, binary in (("agent", T["agent"]), ("sqlite", T["sqlite"])):
                db = self._step(f"{name}: fresh copy of the pristine database", lambda: self._fresh(name))
                res = os.path.join(self.work, f"race_{name}.txt")
                t0 = time.perf_counter()
                with open(res, "wb") as f:
                    self._step(f"{name}: run all {lines:,} transactions", lambda: subprocess.run([binary, "run", db, self.stream], stdout=f, check=True))
                dt = time.perf_counter() - t0
                out[name] = {"seconds": round(dt, 4), "tps": round(lines / dt), "results_sha256": hashlib.sha256(open(res, "rb").read()).hexdigest()}
                shutil.rmtree(db) if os.path.isdir(db) else os.remove(db)
            out["results_equal"] = out["agent"]["results_sha256"] == out["sqlite"]["results_sha256"]
            out["speedup"] = round(out["agent"]["tps"] / out["sqlite"]["tps"], 2)
            self.s.update(race=dict(out, steps=list(self.s["steps"])), phase="idle")
        return self._spawn("race", run)

    # ---- power cut (simulated) ---------------------------------------------------------------------------------
    def powercut(self, commit=None, survive="random", seed=None):
        """Cut the power while the engine, in --fsync mode, commits its N-th state-changing transaction. The engine runs
        under an LD_PRELOAD shim that ends it right after the N-th sync of its log and keeps a copy of every file as it
        was when it was last synced. The crash state is then built as in ProbeExp/bench/e3_powerloss2.py: the durable
        state after `load`, plus some of the 4 KB data pages the process had modified, plus the log as synced at commit
        N-1 with some of the 512-byte sectors of commit N's log record. A correct engine recovers to exactly the state
        after commit N-1 or after commit N. Inputs are a small slice of TPC-H SF1; everything lives under self.scratch
        (memory) and is deleted afterwards."""
        if survive not in SURVIVE: raise ValueError(f"survive must be one of {', '.join(SURVIVE)}")
        if not os.path.isfile(cfg.POWERCUT["shim"]): raise ValueError(f"the power-loss shim {cfg.POWERCUT['shim']} is missing")
        if self.proc is not None and self.proc.poll() is None: raise ValueError("a run is in progress: kill it first")
        commit = int(commit) if commit else None
        seed = int(seed) if seed is not None else int.from_bytes(os.urandom(4), "little") >> 2      # a fresh state for every cut
        def run():
            root = self.scratch
            shutil.rmtree(root, ignore_errors=True); os.makedirs(root)
            try: self.s["powercut"] = self._powercut(root, commit, survive, seed)
            finally: shutil.rmtree(root, ignore_errors=True)
            self.s["phase"] = "idle"
        return self._spawn("power cut", run)

    def _small_inputs(self, csv):
        """A slice of TPC-H SF1 that is consistent in itself: the first customers, their orders among the first lines of
        orders.tbl, and the line items of those orders (the .tbl files are in key order)."""
        src, PC = cfg.TXN["csv_dir"], cfg.POWERCUT
        os.makedirs(csv)
        with open(f"{src}/customer.tbl", "rb") as f, open(f"{csv}/customer.tbl", "wb") as g:
            head = list(itertools.islice(f, PC["customers"])); g.writelines(head)
        custs, keep, last = {ln.split(b"|", 1)[0] for ln in head}, set(), 0
        with open(f"{src}/orders.tbl", "rb") as f, open(f"{csv}/orders.tbl", "wb") as g:
            for ln in itertools.islice(f, PC["orders_head"]):
                a = ln.split(b"|", 2)
                if a[1] in custs: keep.add(a[0]); g.write(ln); last = max(last, int(a[0]))
        n_items = 0
        with open(f"{src}/lineitem.tbl", "rb") as f, open(f"{csv}/lineitem.tbl", "wb") as g:
            for ln in itertools.islice(f, 8 * PC["orders_head"]):
                k = ln.split(b"|", 1)[0]
                if int(k) > last: break
                if k in keep: g.write(ln); n_items += 1
        return {"customers": len(head), "orders": len(keep), "lineitems": n_items}

    def _powercut(self, root, commit, survive, seed):
        T, PC, rnd = cfg.TXN, cfg.POWERCUT, random.Random(seed)
        run = lambda cmd, **kw: subprocess.run(cmd, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, **kw)
        csv, stream, base, ref0 = f"{root}/csv", f"{root}/stream.txt", f"{root}/base", f"{root}/ref0.db"
        inputs = self._step("small inputs: a slice of TPC-H SF1", lambda: self._small_inputs(csv))
        def gen():
            with open(stream, "wb") as f: subprocess.run([sys.executable, T["gen_stream"], csv, str(PC["lines"]), str(T["seed"])], stdout=f, check=True)
        self._step(f"generate a stream of {PC['lines']:,} transactions", gen)
        self._step("agent engine: txn load (the durable state before the run)", lambda: run([T["agent"], "load", csv, base]))
        self._step("SQLite: load", lambda: run([T["sqlite"], "load", csv, ref0]))
        def expected():                            # SQLite's result lines tell which stream lines change the state
            db = self._copy_sqlite(ref0, f"{root}/refrun.db")
            return subprocess.run([T["sqlite"], "run", db, stream], check=True, capture_output=True).stdout.split(b"\n")[:-1]
        exp = self._step("SQLite: run the whole stream (which lines commit, and their results)", expected)
        lines = open(stream, "rb").readlines()
        wline = [i + 1 for i, r in enumerate(exp) if r.startswith(WRITES)]      # stream line of the k-th commit
        if len(wline) < 3: raise RuntimeError("the stream has fewer than three state-changing transactions")
        n = min(max(1, commit), len(wline)) if commit else rnd.randint(2, len(wline) - 1)
        def cut(k, tag):
            live, shadow = f"{root}/live_{tag}", f"{root}/shadow_{tag}"
            shutil.copytree(base, live); shutil.copytree(base, shadow)
            env = dict(os.environ, LD_PRELOAD=PC["shim"], POWERLOSS_AT=str(k), POWERLOSS_SHADOW=shadow)
            p = subprocess.run([T["agent"], "run", live, stream, "--fsync"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=env)
            return live, shadow, p.returncode
        live, shadow, rc = self._step(f"agent engine: run with --fsync, power cut at the sync of commit {n:,}", lambda: cut(n, "n"))
        if rc != 137: raise RuntimeError(f"the engine ended with exit code {rc} instead of being cut at commit {n}")
        wal_n = open(f"{shadow}/wal", "rb").read()
        wal_prev = open(f"{self._step(f'the same run cut at commit {n - 1:,}: the log as last synced before', lambda: cut(n - 1, 'p'))[1]}/wal", "rb").read() \
            if n > 1 else open(f"{base}/wal", "rb").read()
        def build():
            sec, page = PC["sector"], PC["page"]
            sectors = [o for o in range(0, min(len(wal_prev), len(wal_n)), sec) if wal_prev[o:o + sec] != wal_n[o:o + sec]]
            frac = {"random": rnd.choice([0.0, 0.1, 0.5, 0.9, 1.0]), "synced_only": 0.0, "torn": 0.5, "all": 1.0}[survive]
            keep = {"random": [x for x in sectors if rnd.random() < 0.5], "synced_only": [], "torn": sectors[-1:], "all": list(sectors)}[survive]
            state, modified, carried, files = f"{root}/state", 0, 0, 0
            shutil.copytree(base, state)
            for f in sorted(os.listdir(live)):
                if f == "wal" or not os.path.isfile(f"{live}/{f}") or not os.path.exists(f"{base}/{f}"): continue
                A, B = open(f"{live}/{f}", "rb").read(), open(f"{base}/{f}", "rb").read()
                pages = [o for o in range(0, min(len(A), len(B)), page) if A[o:o + page] != B[o:o + page]]
                if not pages and len(A) == len(B): continue
                modified += len(pages); files += 1
                with open(f"{state}/{f}", "r+b") as o:
                    if len(A) > len(B) and rnd.random() < frac: o.seek(len(B)); o.write(A[len(B):])    # the file had grown and the growth reached the disk
                    for off in pages:
                        if rnd.random() < frac: o.seek(off); o.write(A[off:off + page]); carried += 1
            w = bytearray(wal_prev)
            for x in keep: w[x:x + sec] = wal_n[x:x + sec]
            open(f"{state}/wal", "wb").write(bytes(w))
            return state, {"modified": modified, "survived": carried, "fraction": frac, "files": files, "bytes": page}, \
                {"of_record": len(sectors), "survived": len(keep), "bytes": sec}
        state, pages, sectors = self._step("build the state on the disk after the cut", build)
        L_prev, L_n = (wline[n - 2] if n > 1 else 0), wline[n - 1]
        L = self._step("agent engine: recover, txn info -> L", lambda: int(subprocess.run([T["agent"], "info", state], capture_output=True, check=True).stdout.split()[0]))
        h_agent = self._step("agent engine: txn dump | sha256", lambda: _sha_of([T["agent"], "dump", state]))
        def reference():
            db, prefix = self._copy_sqlite(ref0, f"{root}/ref.db"), f"{root}/prefix.txt"
            open(prefix, "wb").writelines(lines[:L])
            run([T["sqlite"], "run", db, prefix])
            return _sha_of([T["sqlite"], "dump", db])
        h_sqlite = self._step(f"SQLite: fresh database, stream lines 1..{L:,}, dump | sha256", reference)
        def carry_on():
            rest = f"{root}/rest.txt"; open(rest, "wb").writelines(lines[L:L + PC["continue_lines"]])
            r = subprocess.run([T["agent"], "run", state, rest], capture_output=True)
            return r.returncode == 0 and r.stdout.split(b"\n")[:-1] == exp[L:L + PC["continue_lines"]]
        cont = self._step(f"agent engine: continue with the next {PC['continue_lines']} stream lines, compare the results", carry_on)
        to = "N" if L == L_n else "N-1" if L == L_prev else "unexpected"
        return {"ts": time.time(), "commit": n, "commits_in_stream": len(wline), "stream_lines": len(lines), "exit_at_cut": rc, "survive": survive,
                "survive_text": SURVIVE[survive], "seed": seed, "inputs": inputs, "data_pages": pages, "log_sectors": sectors, "L": L, "L_prev": L_prev,
                "L_n": L_n, "recovered_to": to, "recovered_commit": n if to == "N" else n - 1 if to == "N-1" else None, "agent_sha256": h_agent,
                "sqlite_sha256": h_sqlite, "equal": h_agent == h_sqlite, "continues": bool(cont), "continue_lines": PC["continue_lines"],
                "ok": to != "unexpected" and h_agent == h_sqlite and bool(cont), "steps": list(self.s["steps"])}

    @staticmethod
    def _copy_sqlite(src, dst):
        for ext in ("", "-wal", "-shm"):
            if os.path.exists(dst + ext): os.remove(dst + ext)
        shutil.copyfile(src, dst)
        return dst
