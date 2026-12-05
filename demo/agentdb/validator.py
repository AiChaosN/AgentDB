"""Differential validation of a candidate program: its results are compared with the reference engine on the development
store for the default and generated parameter sets. A program that passes is *validated* (it agreed with the reference on
every set tried); *verified* is reserved for the facts a loader checked on all of the data."""
import subprocess, time
from decimal import Decimal, InvalidOperation
from . import config as cfg
from .templates import param_sets

REL = 1e-9


def _close(a, b):
    a, b = float(a), float(b); return abs(a - b) <= REL * max(abs(a), abs(b)) + 1e-12


def _field(typ, exp, act):                     # the comparison rules of ProbeExp/param/check.py, copied unchanged
    if exp == act: return "exact"
    if exp == "NULL" or act == "NULL": return "fail"
    try:
        if typ.startswith("DECIMAL"):
            if Decimal(exp) == Decimal(act): return "exact"
            return "approx" if _close(exp, act) else "fail"
        if typ in ("DOUBLE", "FLOAT"): return "exact" if _close(exp, act) else "fail"
        if "INT" in typ: return "exact" if int(exp) == int(act) else "fail"
    except (InvalidOperation, ValueError):
        return "fail"
    return "fail"


def compare(types, exp_rows, act_rows):
    """-> ("EXACT" | "APPROX" | "FAIL", why). DECIMAL must be numerically identical, DOUBLE within 1e-9 relative."""
    if len(exp_rows) != len(act_rows): return "FAIL", f"row count: expected {len(exp_rows)}, got {len(act_rows)}"
    worst = "exact"
    for i, (e, a) in enumerate(zip(exp_rows, act_rows)):
        if len(e) != len(a): return "FAIL", f"row {i+1}: expected {len(e)} fields, got {len(a)}: {'|'.join(a)[:200]}"
        for j, (t, x, y) in enumerate(zip(types, e, a)):
            r = _field(t, x, y)
            if r == "fail": return "FAIL", f"row {i+1} col {j+1} ({t}): expected {x!r}, got {y!r}"
            if r == "approx": worst = "approx"
    return ("EXACT", "") if worst == "exact" else ("APPROX", "DECIMAL column(s) not exact")


def parse_paths(stderr):
    """`PATH <fact>=<fast|general|refuse>` lines a program wrote to stderr -> {fact: choice}."""
    out = {}
    for ln in stderr.splitlines():
        w = ln.split()
        if len(w) >= 2 and w[0] == "PATH" and "=" in w[1]:
            k, v = w[1].split("=", 1); out[k] = v
    return out


def run_program(binary, store_dir, threads, params, timeout=None):
    """Run `<binary> <store_dir> <threads> <p1> .. <pn>` -> (exit code, rows, stderr, wall-clock seconds of the process)."""
    t0 = time.perf_counter()
    try:
        r = subprocess.run([binary, store_dir, str(threads), *map(str, params)], capture_output=True,
                           timeout=timeout or cfg.PROGRAM_TIMEOUT_S)
        rc, out, err = r.returncode, r.stdout.decode("utf-8", "replace"), r.stderr.decode("utf-8", "replace")
    except subprocess.TimeoutExpired:
        rc, out, err = -1, "", "timeout"
    except OSError as e:
        rc, out, err = -2, "", str(e)
    dt = time.perf_counter() - t0
    return rc, [ln.split("|") for ln in out.split("\n") if ln != ""], err.strip()[-4000:], dt


class Validator:
    def __init__(self, reference, versions=None):
        self.reference, self.versions = reference, versions

    def validate(self, t, binary, n=None, seed=1):
        """Run `binary` for the default parameter set and n generated sets at each thread count of cfg.VERIFY_THREADS
        on the family's development store (its current version; store and reference are taken from the same snapshot).
        Validated = every run EXACT or REFUSED (exit 3) and the default set EXACT."""
        dataset = cfg.family_dev(t.family)
        snap = self.versions.current(dataset) if self.versions else {"version": 0, **cfg.DATASETS[dataset]}
        store, t0, runs = snap["store_dir"], time.time(), []
        for k, params in enumerate(param_sets(t, cfg.VERIFY_SETS if n is None else n, seed)):
            try: expected, t_ref = self.reference.run(t, params, dataset, cfg.VERIFY_THREADS[-1], db=snap["reference_db"])
            except Exception as e:             # the reference rejects these values (outside the domain): not a test
                runs.append({"params": params, "threads": None, "verdict": "SKIPPED", "why": f"reference: {e}"[:200], "default": k == 0})
                continue
            for threads in cfg.VERIFY_THREADS:
                rc, rows, err, dt = run_program(binary, store, threads, params)
                if rc == 0: verdict, why = compare(t.types, expected, rows)
                elif rc == 3: verdict, why = "REFUSED", err
                else: verdict, why = "ERROR", f"exit {rc}: {err}"
                runs.append({"params": params, "threads": threads, "verdict": verdict, "why": why[:300], "default": k == 0,
                             "paths": parse_paths(err),
                             "seconds": round(dt, 5), "reference_seconds": round(t_ref, 5), "rows": len(rows)})
        ok = all(r["verdict"] in ("EXACT", "REFUSED", "SKIPPED") for r in runs) and \
            any(r["default"] for r in runs) and all(r["verdict"] == "EXACT" for r in runs if r["default"])
        counts = {}
        for r in runs: counts[r["verdict"]] = counts.get(r["verdict"], 0) + 1
        return {"validated": ok, "dataset": dataset, "version": snap["version"], "threads": list(cfg.VERIFY_THREADS), "counts": counts,
                "runs": runs, "ts": t0, "seconds": round(time.time() - t0, 3)}
