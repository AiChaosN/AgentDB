"""The crash demonstration: run a transaction stream on the agent-written engine, SIGKILL it when asked, let it
recover, and compare its state with SQLite after the same number of stream lines. Also a throughput race."""
import hashlib, itertools, json, os, shutil, signal, subprocess, sys, threading, time
from . import config as cfg

WRITES = (b"NO|", b"PAY|", b"SHIP|", b"DEL|")  # result prefixes of successful state-changing transactions


def _sha_of(cmd):
    """sha256 of a command's standard output (the dumps are about 1 GB of text)."""
    p, h = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL), hashlib.sha256()
    for chunk in iter(lambda: p.stdout.read(1 << 22), b""): h.update(chunk)
    if p.wait() != 0: raise RuntimeError(f"{' '.join(cmd[:2])} exited with {p.returncode}")
    return h.hexdigest()


class TxnDemo:
    def __init__(self):
        self.dir = cfg.TXN_DIR or os.path.join(cfg.VAR, "txn")              # stream and pristine databases (built once)
        self.work = os.path.join(cfg.VAR, "txn_work")                       # copies that the runs modify
        self.stream, self.agent0, self.sqlite0 = (os.path.join(self.dir, x) for x in ("stream.txt", "agent_pristine", "sqlite_pristine.db"))
        self.lock, self.busy, self.proc, self.t_run = threading.Lock(), None, None, 0.0
        self.s = {"phase": "idle", "prepared": None, "steps": [], "run": None, "result": None, "race": None, "error": None}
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
