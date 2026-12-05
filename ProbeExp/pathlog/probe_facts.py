#!/usr/bin/env python3
"""Supplementary probe (NOT part of the 502 runs): what do the programs do when a fact is absent / recorded as false?

Every store the loader builds satisfies the structural facts (sort order, CSR offsets, zone maps, resolved foreign
keys, ...), so the campaign stores never exercise the corresponding fallbacks. This probe makes catalog variants of
ONE existing store without writing any data: probe_stores/<variant>/ contains symbolic links to the table directories
of the base store and an edited copy of its catalog.txt in which one group of facts is removed or set to "does not
hold". The data itself still has the property, so the right answer is the answer on the unedited store:
   reference = stdout of the ORIGINAL binary on the unedited base store (parameter sets taken from the campaign,
               where they were compared with DuckDB: all EXACT)
   EXACT    stdout byte-identical to the reference        REFUSED  exit code 3
   WRONG    exit 0, different stdout                      CRASH    any other exit code / signal / timeout
Both the original and the instrumented binary are run on every variant; the PATH lines come from the instrumented one.

   probe_facts.py [--base sf2_fresh] [--nparams 3] [--out probe_results.json]"""
import argparse, collections, difflib, json, os, random, re, shutil, sys

sys.dont_write_bytecode = True
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import run_pathlog as rp        # noqa: E402

X = rp.X


def drop_fact(table, key):
    return lambda L: [l for l in L if not re.match(rf"fact\s+{table}\s+{re.escape(key)}", l)]


def set_fact(pattern, value):
    return lambda L: [re.sub(rf"^(fact\s+\S+\s+{pattern})=.*$", rf"\1={value}", l) for l in L]


def col_edit(fn, kinds=("col", "rowid", "aux"), table=None, name=None):
    def f(L):
        out = []
        for l in L:
            w = l.split()
            if w and w[0] in kinds and (table is None or w[1] == table) and (name is None or w[2] == name): l = fn(l)
            out.append(l)
        return out
    return f


def chain(*fs):
    def f(L):
        for g in fs: L = g(L)
        return L
    return f


strip_minmax = lambda l: re.sub(r"\s(min|max)=\S+", "", l)
VARIANTS = {
    "unchanged": lambda L: L,
    "no_li_offsets": drop_fact("orders", "li_offsets="),
    "no_clustered": drop_fact("lineitem", "clustered_by_order="),
    "fk_valid_0": set_fact(r"fk_valid\.\S+?", "0"),
    "o_orderdate_unsorted": col_edit(lambda l: re.sub(r"\s(sorted|strict)=1", r" \1=0", l), table="orders", name="o_orderdate"),
    "no_zone_maps": col_edit(lambda l: l.replace(" zone=1", " zone=0")),
    "no_spread": drop_fact("lineitem", "spread."),
    "no_ps_offsets": drop_fact("part", "ps_offsets="),
    "no_order_fact": drop_fact(r"\S+", "order="),
    "no_minmax": col_edit(strip_minmax),
    "no_minmax_value_cols": col_edit(strip_minmax, kinds=("col",)),      # rowid / offsets columns keep min/max
    "pk_dense_0": chain(set_fact("pk_dense", "0"), drop_fact(r"\S+", "pk_base=")),
    "pk_unique_0": set_fact("pk_unique", "0"),
}
VARIANTS["no_facts_at_all"] = chain(*[VARIANTS[v] for v in ("no_li_offsets", "no_clustered", "fk_valid_0", "o_orderdate_unsorted",
                                                             "no_zone_maps", "no_spread", "no_ps_offsets", "no_order_fact",
                                                             "no_minmax", "pk_dense_0")])


def make_store(base, name):
    d = f"{HERE}/probe_stores/{name}"
    shutil.rmtree(d, ignore_errors=True); os.makedirs(d)
    for t in os.listdir(base):
        if os.path.isdir(f"{base}/{t}"): os.symlink(f"{base}/{t}", f"{d}/{t}")
    L = open(f"{base}/catalog.txt").read().split("\n")
    new = VARIANTS[name](L)
    open(f"{d}/catalog.txt", "w").write("\n".join(new))
    d_ = list(difflib.unified_diff(L, new, lineterm='', n=0))
    return d, f"{sum(x.startswith('-') and not x.startswith('---') for x in d_)} catalog lines removed/changed, {sum(x.startswith('+') and not x.startswith('+++') for x in d_)} written instead"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="sf2_fresh"); ap.add_argument("--nparams", type=int, default=3)
    ap.add_argument("--out", default=f"{HERE}/probe_results.json"); ap.add_argument("--variants", default=",".join(VARIANTS))
    a = ap.parse_args()
    ra = rp.load_run_adv()
    base = rp.STORES[a.base]
    adv = json.load(open(f"{X}/results/adv.json"))[a.base]
    params = {}
    for q in ra.Q:      # the first parameter sets of the campaign for this store (all compared with DuckDB there)
        ps, seen = [], set()
        for p in ra.param_sets(q, random.Random(sum(map(ord, a.base + q))), rp.NPARAMS):
            if tuple(p) not in seen and f"ref {' '.join(p)}" not in adv[f"param/{q}"]: seen.add(tuple(p)); ps.append(p)
        params[q] = ps[:a.nparams]
        for p in params[q]:
            for s in ("param", "param_m2"):
                for t in ("1", "32"): assert adv[f"{s}/{q}"][f"t{t} {' '.join(p)}"][0] == "EXACT"
    ref = {}
    for s in ("param", "param_m2"):
        for q in ra.Q:
            for p in params[q]:
                for t in ("1", "32"):
                    rc, out, err = rp.run(f"{X}/{s}/agents/{q}/{q}", [base, t] + p)
                    assert rc == 0, (s, q, p, rc, err)
                    ref[(s, q, t, tuple(p))] = out
    runs = []
    for v in a.variants.split(","):
        d, changed = make_store(base, v)
        print(f"\n== {v}: {changed} (base {a.base})", flush=True)
        for s in ("param", "param_m2"):
            for q in ra.Q:
                outc, labels = collections.Counter(), collections.Counter()
                for p in params[q]:
                    for t in ("1", "32"):
                        r = rp.one(s, q, v, d, t, p, None)
                        irc, iout, _ = rp.run(f"{HERE}/{s}/{q}/{q}", [d, t] + p)       # second execution: compare with the reference
                        o = "REFUSED" if irc == 3 else f"CRASH({irc})" if irc != 0 else "EXACT" if iout == ref[(s, q, t, tuple(p))] else "WRONG"
                        r["outcome"] = o; r["variant"] = v; del r["store"]
                        runs.append(r); outc[o] += 1
                        for l, val in r["paths"].items():
                            if val != "fast": labels[f"{l}={val}"] += 1
                        if not r["identical"]: outc["(instrumented != original)"] += 1
                print(f"   {s + '/' + q:13s} {dict(outc)}  not fast: {', '.join(sorted(labels)) or '-'}", flush=True)
                for r in runs[-len(params[q]) * 2:]:
                    if r["outcome"] not in ("EXACT", "REFUSED"): print(f"        {r['outcome']} t{r['threads']} {r['params']} {r.get('other_stderr', '')}")
    json.dump({"meta": {"what": __doc__.split("\n")[0], "base_store": os.path.relpath(base, X), "params": params,
                        "variants": list(a.variants.split(","))}, "runs": runs}, open(a.out, "w"), indent=1)
    print(f"\nwritten {a.out}: {len(runs)} runs; outcomes {dict(collections.Counter(r['outcome'] for r in runs))}")


if __name__ == "__main__":
    main()
