#!/usr/bin/env python3
"""Run the path-logging copies of the parameterized query programs (ProbeExp/pathlog/<set>/<q>/<q>, built by
instrument.py) on exactly the (store, parameter set, thread count) combinations of the adversarial campaign
(adv/run_adv.py --sets param,param_m2 --nparams 8, stores adv_sparse/wide/strings/tiny/single + sf2_fresh + sf10:
502 runs per program set), and record which decisions every run took.

   run_pathlog.py [--sets param,param_m2] [--stores a,b] [--queries q01,..] [--out results/pathlog.json]
                  [--extras FILE]   also run the combinations that are NOT part of the 502 (the parameter set the
                                    reference engine could not evaluate, and the SF1 development store) -> FILE

The run list is regenerated with run_adv.param_sets() and run_adv's seed (random.Random(sum(map(ord, name + q)))) and
is checked against the keys recorded in results/adv.json: the script stops if they differ.
Per run: the original binary and the instrumented binary are started with the same arguments; stdout must be
byte-identical and the exit codes equal. stderr lines "PATH <label>=<fast|general|refuse>" are collected.
Class of a run: refuse (exit code 3 or a refuse line) > general (at least one general line) > fast (all lines fast).
No timing is taken. Runs are sequential."""
import argparse, collections, importlib.util, json, os, random, resource, subprocess, sys, time

sys.dont_write_bytecode = True   # importing adv/run_adv.py must not leave a __pycache__ outside ProbeExp/pathlog

HERE = os.path.dirname(os.path.abspath(__file__))
X = os.path.abspath(os.path.join(HERE, ".."))
NPARAMS = 8                      # reproduces the keys of results/adv.json (verified below)
STORES = {                       # name used by run_adv (it seeds the parameter generator) -> store directory
    "adv_sparse": f"{X}/adv/stores/adv_sparse", "adv_wide": f"{X}/adv/stores/adv_wide",
    "adv_strings": f"{X}/adv/stores/adv_strings", "adv_tiny": f"{X}/adv/stores/adv_tiny",
    "adv_single": f"{X}/adv/stores/adv_single", "sf2_fresh": f"{X}/adv/stores/sf2_fresh",
    "sf10": f"{X}/stores/agent_sf10",
}
EXTRA_STORES = {"sf1": f"{X}/stores/agent_sf1"}      # not part of the 502 runs per set


def load_run_adv():
    spec = importlib.util.spec_from_file_location("run_adv", f"{X}/adv/run_adv.py")
    m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
    return m


def run(exe, args, timeout=600):
    try:
        p = subprocess.run([exe] + args, capture_output=True, timeout=timeout,
                           preexec_fn=lambda: resource.setrlimit(resource.RLIMIT_CORE, (0, 0)))   # a crashing program leaves no core
        return p.returncode, p.stdout, p.stderr.decode(errors="replace")
    except subprocess.TimeoutExpired:
        return -999, b"", "timeout"


def classify(rc, paths):
    vals = set(paths.values())
    if rc == 3 or "refuse" in vals: return "refuse"
    if rc != 0: return "crash"
    if "general" in vals: return "general"
    return "fast" if vals else "none"


def one(s, q, name, store, t, ps, adv_outcome):
    args = [store, t] + ps
    orc, oout, oerr = run(f"{X}/{s}/agents/{q}/{q}", args)
    irc, iout, ierr = run(f"{HERE}/{s}/{q}/{q}", args)
    order, paths, conflicts = [], {}, []
    for ln in ierr.split("\n"):
        if not ln.startswith("PATH "): continue
        label, _, val = ln[5:].rpartition("=")
        if label in paths and paths[label] != val: conflicts.append(label)
        if label not in paths: order.append(label)
        paths[label] = val
    other = [ln for ln in ierr.split("\n") if ln and not ln.startswith("PATH ")]
    rec = {"set": s, "query": q, "store": name, "threads": int(t), "params": ps, "exit_code": irc,
           "paths": {k: paths[k] for k in order}, "identical": bool(oout == iout and orc == irc),
           "class": classify(irc, paths), "orig_exit_code": orc, "stdout_bytes": len(iout)}
    if adv_outcome is not None: rec["adv_outcome"] = adv_outcome
    if conflicts: rec["conflicting_labels"] = conflicts
    if other: rec["other_stderr"] = other[:5]
    if oerr.strip(): rec["orig_stderr"] = oerr.strip().split("\n")[:5]
    return rec


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sets", default="param,param_m2"); ap.add_argument("--stores", default=",".join(STORES))
    ap.add_argument("--queries", default=""); ap.add_argument("--out", default=f"{X}/results/pathlog.json")
    ap.add_argument("--extras", default="", help="write the runs outside the 502 to this file")
    a = ap.parse_args()
    ra = load_run_adv()
    adv = json.load(open(f"{X}/results/adv.json"))
    queries = [q for q in ra.Q if not a.queries or q in a.queries.split(",")]
    sets = a.sets.split(",")
    full = (sets == ["param", "param_m2"] and a.stores == ",".join(STORES) and not a.queries)

    # ---- run list = what run_adv ran (regenerated, then compared with the recorded keys)
    todo, extra = [], []
    for name in a.stores.split(","):
        store = STORES[name]
        if not os.path.exists(f"{store}/catalog.txt"): sys.exit(f"store missing: {store}")
        for s in sets:
            for q in queries:
                rnd = random.Random(sum(map(ord, name + q)))
                recorded = adv[name][f"{s}/{q}"]
                mine, seen = [], set()
                for ps in ra.param_sets(q, rnd, NPARAMS):
                    if tuple(ps) in seen: continue          # run_adv keys its results by the parameter string
                    seen.add(tuple(ps))
                    if f"ref {' '.join(ps)}" in recorded:    # reference engine failed: run_adv did not run the programs
                        extra += [(s, q, name, store, t, ps) for t in ("1", "32")]; continue
                    for t in ("1", "32"):
                        mine.append(f"t{t} {' '.join(ps)}")
                        todo.append((s, q, name, store, t, ps, recorded.get(f"t{t} {' '.join(ps)}", [None])[0]))
                if mine != [k for k in recorded if not k.startswith("ref ")]:
                    sys.exit(f"run list for {name} {s}/{q} differs from results/adv.json")
    per_set = collections.Counter(r[0] for r in todo)
    print("run list reproduces results/adv.json:", dict(per_set), flush=True)
    if full and any(per_set[s] != 502 for s in sets): sys.exit("expected 502 runs per set")
    for s in sets:
        for q in queries:
            for exe in (f"{X}/{s}/agents/{q}/{q}", f"{HERE}/{s}/{q}/{q}"):
                if not os.access(exe, os.X_OK): sys.exit(f"binary missing: {exe} (run instrument.py)")

    runs, t0 = [], time.time()
    for i, (s, q, name, store, t, ps, outcome) in enumerate(todo):
        runs.append(one(s, q, name, store, t, ps, outcome))
        if (i + 1) % 100 == 0: print(f"  {i + 1}/{len(todo)} runs, {time.time() - t0:.0f} s", flush=True)
    res = {"meta": {
        "what": "decisions taken by the instrumented copies (ProbeExp/pathlog) on the run list of the adversarial campaign",
        "composition": "stores x queries x parameter sets of adv/run_adv.py (--nparams 8, same seed), deduplicated, "
                       "without the parameter sets the reference engine could not evaluate; threads 1 and 32",
        "runs_per_set": dict(per_set), "stores": {n: os.path.relpath(STORES[n], X) for n in a.stores.split(",")},
        "class": "refuse: exit code 3 / a refuse line; general: at least one PATH line = general; fast: every PATH line = fast",
        "identical": "stdout byte-identical to the original binary's stdout AND same exit code, same arguments",
        "created": time.strftime("%Y-%m-%d %H:%M:%S")}, "runs": runs}
    json.dump(res, open(a.out, "w"), indent=1)
    summarize(runs)
    print(f"written {a.out}: {len(runs)} runs")

    if a.extras:
        ex = [one(*e, None) for e in extra]
        for name, store in EXTRA_STORES.items():
            for s in sets:
                for q in queries:
                    rnd = random.Random(sum(map(ord, name + q)))
                    seen = set()
                    for ps in ra.param_sets(q, rnd, NPARAMS):
                        if tuple(ps) in seen: continue
                        seen.add(tuple(ps))
                        ex += [one(s, q, name, store, t, ps, None) for t in ("1", "32")]
        json.dump({"meta": {"what": "runs that are NOT part of the 502 per set: parameter sets without a reference answer, "
                                    "and the SF1 development store (stores/agent_sf1); same record format as results/pathlog.json"},
                   "runs": ex}, open(a.extras, "w"), indent=1)
        print(f"\n--- extras ({len(ex)} runs, not part of the 502) ---")
        summarize(ex)
        print(f"written {a.extras}")


def summarize(runs):
    C = collections.Counter
    print(f"\ntotal runs {len(runs)}; identical to the original {sum(r['identical'] for r in runs)}; "
          f"exit codes {dict(C(r['exit_code'] for r in runs))}; conflicting labels {sum('conflicting_labels' in r for r in runs)}")
    stores = list(dict.fromkeys(r["store"] for r in runs)); sets = list(dict.fromkeys(r["set"] for r in runs))
    print("\nruns per store and class:")
    for s in sets + ["both"]:
        for st in stores:
            c = C(r["class"] for r in runs if r["store"] == st and (s == "both" or r["set"] == s))
            print(f"  {s:9s} {st:12s} all-fast {c['fast']:4d}  >=1 general {c['general']:4d}  refuse {c['refuse']:3d}"
                  + (f"  other {dict((k, v) for k, v in c.items() if k not in ('fast', 'general', 'refuse'))}" if set(c) - {'fast', 'general', 'refuse'} else ""))
        c = C(r["class"] for r in runs if s == "both" or r["set"] == s)
        print(f"  {s:9s} {'TOTAL':12s} all-fast {c['fast']:4d}  >=1 general {c['general']:4d}  refuse {c['refuse']:3d}")
    print("\nper program and store: labels that were general in at least one run (n runs of N); everything else fast")
    for s in sets:
        for q in dict.fromkeys(r["query"] for r in runs):
            for st in stores:
                rs = [r for r in runs if r["set"] == s and r["query"] == q and r["store"] == st]
                if not rs: continue
                g = C(l for r in rs for l, v in r["paths"].items() if v != "fast")
                f = sorted(set(l for r in rs for l, v in r["paths"].items() if v == "fast"))
                print(f"  {s}/{q} {st:12s} N={len(rs):2d} general: {', '.join(f'{l} ({n})' for l, n in sorted(g.items())) or '-'}")
                print(f"      fast: {', '.join(f)}")


if __name__ == "__main__":
    main()
