#!/usr/bin/env python3
"""Tables from results/pathlog.json (or another file in the same format):  summarize.py [file.json]
   1. runs per store and class            2. runs per program and store (fast/general/refuse)
   3. label -> programs that reach it -> stores where it was general / refuse
   4. coverage: outcomes that the instrumented sources can print but that no run printed"""
import collections, json, os, re, sys

HERE = os.path.dirname(os.path.abspath(__file__))
X = os.path.abspath(os.path.join(HERE, ".."))
SETS = ["param", "param_m2"]; QS = ["q01", "q06", "q03", "q09", "q18"]


def inventory(s, q):
    """(label, value) pairs the instrumented source of one program can print"""
    src = open(f"{HERE}/{s}/{q}/{q}.cpp").read()
    inv = set()
    for macro, vals in (("PL_DECIDE", ("fast", "general")), ("PL_REQUIRE", ("fast", "refuse")), ("PL_CHECK", ("general",)),
                        ("PL_FAST", ("fast",)), ("PL_GENERAL", ("general",)), ("PL_REFUSE", ("refuse",))):
        for m in re.finditer(macro + r'\("([^"]+)"', src):
            inv |= {(m.group(1), v) for v in vals}
    for m in re.finditer(r'pathlog::emit\([^?]+\? "([^"]+)" : "([^"]+)", "fast"\)', src):
        inv |= {(m.group(1), "fast"), (m.group(2), "fast")}
    if 'PL_REQUIRE(("pk_unique." + t->name).c_str()' in src:
        for t in ("part", "partsupp", "supplier", "nation", "orders"): inv |= {(f"pk_unique.{t}", "fast"), (f"pk_unique.{t}", "refuse")}
    return inv


def main():
    f = sys.argv[1] if len(sys.argv) > 1 else f"{X}/results/pathlog.json"
    runs = json.load(open(f))["runs"]
    C = collections.Counter
    stores = list(dict.fromkeys(r["store"] for r in runs))
    print(f"{f}: {len(runs)} runs, identical to the original: {sum(r['identical'] for r in runs)}, exit codes {dict(C(r['exit_code'] for r in runs))}")

    print("\n1. runs per store: all decisions fast / at least one general / refuse")
    print(f"   {'store':12s} " + " ".join(f"{s:>16s}" for s in SETS + ["both"]))
    for st in stores + ["TOTAL"]:
        cells = []
        for s in SETS + ["both"]:
            c = C(r["class"] for r in runs if (st == "TOTAL" or r["store"] == st) and (s == "both" or r["set"] == s))
            cells.append(f"{c['fast']:4d}/{c['general']:4d}/{c['refuse']:2d}" + ("" if not set(c) - {"fast", "general", "refuse"} else "!"))
        print(f"   {st:12s} " + " ".join(f"{x:>16s}" for x in cells))

    print("\n2. runs per program and store: fast/general (refuse = 0 everywhere unless shown)")
    print(f"   {'program':13s} " + " ".join(f"{st:>11s}" for st in stores))
    for s in SETS:
        for q in QS:
            cells = []
            for st in stores:
                c = C(r["class"] for r in runs if r["set"] == s and r["query"] == q and r["store"] == st)
                cells.append(f"{c['fast']}/{c['general']}" + (f"/R{c['refuse']}" if c["refuse"] else ""))
            print(f"   {s + '/' + q:13s} " + " ".join(f"{x:>11s}" for x in cells))

    print("\n3. label -> programs that reached it (runs) -> where it was not fast")
    lab = collections.defaultdict(lambda: collections.defaultdict(C))      # label -> program -> Counter(value)
    bad = collections.defaultdict(lambda: collections.defaultdict(C))      # label -> store -> Counter(program) for general/refuse
    for r in runs:
        for l, v in r["paths"].items():
            lab[l][f"{r['set']}/{r['query']}"][v] += 1
            if v != "fast": bad[l][r["store"]][f"{r['set']}/{r['query']}:{v}"] += 1
    for l in sorted(lab):
        progs = ", ".join(f"{p} {sum(c.values())}" for p, c in lab[l].items())
        where = "; ".join(f"{st}: " + ", ".join(f"{p} x{n}" for p, n in c.items()) for st, c in bad[l].items()) or "never (fast in every run)"
        print(f"   {l}\n      reached by: {progs}\n      not fast:   {where}")

    print("\n4. coverage: outcomes the instrumented sources can print that no run printed")
    for s in SETS:
        for q in QS:
            seen = {(l, v) for r in runs if r["set"] == s and r["query"] == q for l, v in r["paths"].items()}
            inv = inventory(s, q)
            miss = sorted(inv - seen)
            extra = sorted(seen - inv)
            g = [l for l, v in miss if v == "general"]; rf = sorted(set(l for l, v in miss if v == "refuse")); fa = [l for l, v in miss if v == "fast"]
            print(f"   {s}/{q}: {len(inv)} possible outcomes, {len(seen)} seen")
            print(f"      general never seen: {', '.join(g) or '-'}")
            print(f"      fast never seen:    {', '.join(fa) or '-'}")
            print(f"      refuse never seen:  {', '.join(rf) or '-'}")
            if extra: print(f"      NOT IN INVENTORY: {extra}")


if __name__ == "__main__":
    main()
