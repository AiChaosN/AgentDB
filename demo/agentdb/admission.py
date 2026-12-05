"""Admission: when a template is worth a program, decided from what the template has cost so far.

The stage a template still needs (`quick`: its first program; `optimize`: a faster one) is requested once the time
that stage would have saved on the template's executions so far, priced at the machine rate, is worth theta x the
stage's expected cost. What a stage would have saved is the time spent by whatever answers now (the engine; the first
program) times 1 - 1/s, with s the speed-up earlier generations of that stage reached. With theta = 1 this is the
ski-rental break-even for a purchase that leaves a residual cost: whatever the template does afterwards, the total is
at most 2 - 1/s times the cost of the best choice made with hindsight. Mode `always` requests a stage at the first
execution, as the runtime did before the rule existed. A visitor can also request a stage by hand (`force`)."""
import math, statistics, threading
from . import config as cfg


class Admission:
    def __init__(self, cache):
        self.cache, self.lock = cache, threading.Lock()
        self.mode, self.theta, self.usd_per_hour = cfg.ADMISSION, cfg.ADMISSION_THETA, cfg.MACHINE_USD_PER_HOUR
        if self.mode not in ("ski", "always"): raise ValueError(f"unknown admission mode {self.mode!r}")
        self.estimate = cfg.generation_estimate()
        self.spent, self.forced = {}, set()            # (template id, stage) -> [seconds, executions, last run times]; forced stages

    def stage(self, tid):
        """The stage this template still needs, or None once it has an optimized program."""
        return "quick" if not self.cache.best(tid) else "optimize" if not self.cache.get(tid, "optimized") else None

    def record(self, tid, seconds):
        """One execution of the template took the answering side this long."""
        stage = self.stage(tid)
        if stage is None or not seconds: return
        with self.lock:
            s = self.spent.setdefault((tid, stage), [0.0, 0, []])
            s[0] += seconds; s[1] += 1; s[2].append(seconds); del s[2][:-25]

    def set(self, mode=None, theta=None, usd_per_hour=None):
        if mode is not None:
            if mode not in ("ski", "always"): raise ValueError("mode must be 'ski' or 'always'")
            self.mode = mode
        if theta is not None:
            if not 0 <= float(theta) <= 1000: raise ValueError("theta must be between 0 and 1000")
            self.theta = float(theta)
        if usd_per_hour is not None:
            if not 0 < float(usd_per_hour) <= 1e6: raise ValueError("the machine price must be positive")
            self.usd_per_hour = float(usd_per_hour)
        return self.policy()

    def force(self, tid):
        stage = self.stage(tid)
        if stage: self.forced.add((tid, stage))
        return stage

    def policy(self):
        return {"mode": self.mode, "theta": self.theta, "usd_per_hour": self.usd_per_hour, "estimate": self.estimate}

    def state(self, tid):
        """Where a template stands: the stage it needs, what it has spent, what the rule asks for, and whether the
        stage may be requested now (and why)."""
        stage = self.stage(tid)
        if stage is None: return {"stage": None, "admitted": False, "why": "complete"}
        with self.lock: sec, runs, last = self.spent.get((tid, stage), (0.0, 0, []))
        est = self.estimate[stage]; s = max(1.01, float(est.get("speedup") or 2.0))
        need = self.theta * est["usd"] / (1 - 1 / s)       # engine dollars at which the stage would have paid for itself
        have = sec / 3600 * self.usd_per_hour
        why = "always" if self.mode == "always" else "forced" if (tid, stage) in self.forced else "rule" if have >= need else None
        # the projection uses the median of the last runs: a template's first run on a cold cache can take a hundred times longer
        per_run = statistics.median(last) / 3600 * self.usd_per_hour if last else None
        return {"stage": stage, "admitted": why is not None, "why": why, "spent_usd": have, "need_usd": need, "seconds": sec, "executions": runs,
                "median_run_s": statistics.median(last) if last else None,
                "executions_to_go": None if why or not per_run else max(1, math.ceil((need - have) / per_run))}

    def auto_optimize(self):
        """After a first program: under `always` the optimizing stage is queued at once, under `ski` it has to be earned."""
        return self.mode == "always"
