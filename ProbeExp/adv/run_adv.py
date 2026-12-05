#!/usr/bin/env python3
"""Run the generated loader and query programs on the adversarial data sets (adv/gen_adv.py) and classify every outcome.
   run_adv.py [--variants a,b] [--sets e2_query,e2fast,param] [--out results/adv.json]
Outcomes per (program, variant, threads):
   EXACT    same answer as DuckDB           REFUSED  exit code 3 with ASSUMPTION VIOLATED (allowed: never a wrong answer)
   WRONG    exit 0 but a different answer   CRASH    any other exit code / signal / timeout
For the loader: OK = store built and `dump` reproduces every table; otherwise FAIL."""
import argparse, json, os, random, shutil, subprocess, sys, time

X = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
P = os.path.abspath(f"{X}/../pilot")
sys.path.insert(0, f"{P}/bench")
import oracle as pilot_oracle          # noqa: E402
import check as pilot_check            # noqa: E402
import importlib.util
def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path); m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m); return m
par_oracle = _load("par_oracle", f"{X}/param/oracle.py")
par_check = _load("par_check", f"{X}/param/check.py")
Q = ["q01", "q06", "q03", "q09", "q18"]
PARAMS = json.load(open(f"{X}/param/params.json"))


def param_sets(q, rnd, n):
    """default + n random parameter sets, including values outside the data and empty / all-selecting ranges"""
    out = [PARAMS[q]["default"]]
    d = lambda: f"{rnd.randint(1991, 1999)}-{rnd.randint(1, 12):02d}-{rnd.randint(1, 28):02d}"
    for i in range(n):
        if q == "q01": out.append([rnd.choice([d(), d(), "1800-01-01", "2200-12-31"])])
        elif q == "q06":
            a, b = sorted([d(), d()]); lo = rnd.randint(0, 9)
            out.append([a, b, f"0.{lo:02d}", f"0.{min(lo + rnd.randint(0, 4), 99):02d}", str(rnd.choice([1, 10, 24, 25, 50, 51, 1000000]))]
                       if i % 4 else ["1900-01-01", "2200-01-01", "0.00", "1.00", "99999999"])
        elif q == "q03":
            out.append([rnd.choice(["BUILDING", "AUTOMOBILE", "MACHINERY", "HOUSEHOLD", "FURNITURE", "NOSUCH", "S42"]), d(), d()]
                       if i % 4 else ["MACHINERY", "2200-01-01", "1800-01-01"])
        elif q == "q09": out.append([rnd.choice(["green", "red", "blue", "a", "e", "zzzz", "almond antique", "GREEN", "n g", "gree"])])
        elif q == "q18": out.append([rnd.choice(["300", "312", "250.5", "100", "0", "-5", "1", "99999999.99", "49.99", "50"])])
    return out


def run(exe, args, timeout=600):
    try:
        p = subprocess.run([exe] + args, capture_output=True, timeout=timeout)
        return p.returncode, p.stdout.decode(errors="replace"), p.stderr.decode(errors="replace")[-200:]
    except subprocess.TimeoutExpired:
        return -999, "", "timeout"


def classify(rc, out, err, types, exp, compare):
    if rc == 3: return "REFUSED", err.strip().split("\n")[-1][:120]
    if rc != 0: return "CRASH", f"exit {rc}: {err.strip()[-100:]}"
    norm = lambda rows: [["NULL" if f == "None" else f for f in r] for r in rows]     # round-2 programs had no NULL convention
    v, why = par_check.compare(types, norm(exp), norm([ln.split("|") for ln in out.split("\n") if ln != ""]))
    return ("EXACT", "") if v == "EXACT" else ("WRONG", f"{v}: {why}"[:160])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--variants", default="sparse,wide,strings,tiny,single"); ap.add_argument("--sets", default="e2_query,e2fast")
    ap.add_argument("--out", default=f"{X}/results/adv.json"); ap.add_argument("--nparams", type=int, default=6)
    ap.add_argument("--extra", default="", help="name=dataset_dir=store_dir[,...]: existing stores to test as well")
    a = ap.parse_args()
    res = json.load(open(a.out)) if os.path.exists(a.out) else {}
    todo = [(f"adv_{v}", f"{X}/adv/data/adv_{v}", f"{X}/adv/stores/adv_{v}", True) for v in a.variants.split(",") if v]
    todo += [tuple(e.split("=")) + (False,) for e in a.extra.split(",") if e]
    for name, ds, store, build in todo:
        R = res.setdefault(name, {})
        if not build: R.setdefault("loader", {"load_exit": 0, "roundtrip": "store built separately"})
        elif not os.path.isdir(store) or "loader" not in R:
            shutil.rmtree(store, ignore_errors=True); os.makedirs(os.path.dirname(store), exist_ok=True)
            rc, out, err = run(f"{X}/e1_ingest/agent/load", [f"{ds}/csv", store, "32"])
            rt = subprocess.run([sys.executable, f"{X}/bench/e1_roundtrip.py", f"{X}/e1_ingest/agent", f"{ds}/csv", store],
                                capture_output=True, text=True) if rc == 0 else None
            R["loader"] = {"load_exit": rc, "roundtrip": (rt.stdout.strip().split("\n")[-1] if rt else "not run"), "stderr": err}
            print(name, "loader", R["loader"], flush=True)
        if R["loader"]["load_exit"] != 0: json.dump(res, open(a.out, "w"), indent=1); continue
        for s in a.sets.split(","):
            for q in Q:
                exe = f"{X}/{s}/agents/{q}/{q}"
                if not os.path.exists(exe): continue
                key = f"{s}/{q}"; R[key] = {}
                if s.startswith("param"):
                    rnd = random.Random(sum(map(ord, name + q)))
                    for ps in param_sets(q, rnd, a.nparams):
                        try: types, exp = par_oracle.expected(q, ds, ps)
                        except Exception as e:          # the reference engine itself fails (e.g. DECIMAL overflow): no answer to compare
                            R[key][f"ref {' '.join(ps)}"] = ("REF_ERROR", str(e)[:100]); continue
                        for t in ("1", "32"):
                            R[key][f"t{t} {' '.join(ps)}"] = classify(*run(exe, [store, t] + ps), types, exp, par_check.compare)
                else:
                    types, exp = pilot_oracle.expected(q, ds)
                    for t in ("1", "32"):
                        R[key][f"t{t}"] = classify(*run(exe, [store, t]), types, exp, pilot_check.compare)
                tally = {}
                for o, _ in R[key].values(): tally[o] = tally.get(o, 0) + 1
                bad = [(k, w) for k, (o, w) in R[key].items() if o in ("WRONG", "CRASH")][:2]
                print(name, key, tally, bad if bad else "", flush=True)
                json.dump(res, open(a.out, "w"), indent=1)
    json.dump(res, open(a.out, "w"), indent=1)


if __name__ == "__main__":
    main()
