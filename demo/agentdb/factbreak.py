"""Stores from which a recorded fact has been withdrawn, to show what a program does without it.

A variant is the development store of TPC-H with an edited catalog.txt: the table directories are symbolic links to
the unchanged data, so the right answer is still the reference engine's. The edits are those of the experiment in
ProbeExp/pathlog/probe_facts.py (24 refusals and 18 crashes in 840 runs, no wrong answer):
  nokey     every `pk_unique=1` reads `pk_unique=0`: the loader no longer vouches that primary keys are unique.
            Programs that join through a key check this fact and refuse (exit 3, ASSUMPTION VIOLATED).
  nominmax  the minimum and maximum of the value columns are gone. One program (Q9) reads a missing minimum as zero
            and crashes; the others take a general path.
Either way the runtime answers with the reference engine. A program that returned a wrong answer instead of refusing
or crashing would not be caught here: only a run that is also compared with the reference shows it."""
import os, re, shutil
from . import config as cfg

_strip_minmax = lambda l: re.sub(r"\s(min|max)=\S+", "", l) if l.split()[:1] == ["col"] else l
VARIANTS = {
    "nokey": {"label": "TPC-H SF1, fact withdrawn: keys not recorded as unique",
              "what": "catalog.txt says pk_unique=0 for every table: the loader does not vouch that primary keys are unique",
              "expect": "programs that rely on unique keys refuse (exit 3) and DuckDB answers",
              "edit": lambda L: [re.sub(r"^(fact\s+\S+\s+pk_unique)=.*$", r"\1=0", l) for l in L]},
    "nominmax": {"label": "TPC-H SF1, facts withdrawn: minimum and maximum of value columns",
                 "what": "catalog.txt no longer records min= and max= of the value columns",
                 "expect": "Q9's program reads a missing minimum as zero and crashes, DuckDB answers; the others take a general path",
                 "edit": lambda L: [_strip_minmax(l) for l in L]},
}


def install(base="tpch_sf1"):
    """Build the variants of `base` under VAR/factbreak and register them as datasets -> names registered."""
    d0 = cfg.DATASETS.get(base)
    if not d0 or not cfg.dataset_status(base)[0]: return []
    out = []
    for key, v in VARIANTS.items():
        name, d = f"{base}_{key}", os.path.join(cfg.VAR, "factbreak", f"{base}_{key}")
        shutil.rmtree(d, ignore_errors=True); os.makedirs(d)
        for t in sorted(os.listdir(d0["store_dir"])):
            src = os.path.join(d0["store_dir"], t)
            if os.path.isdir(src): os.symlink(src, os.path.join(d, t))
        old = open(os.path.join(d0["store_dir"], "catalog.txt"), encoding="utf-8").read().split("\n")
        new = v["edit"](old)
        open(os.path.join(d, "catalog.txt"), "w", encoding="utf-8").write("\n".join(new))
        cfg.DATASETS[name] = dict(d0, dev=False, label=v["label"], store_dir=d,
                                  withdrawn={"base": base, "what": v["what"], "expect": v["expect"],
                                             "lines_changed": sum(a != b for a, b in zip(old, new))})
        out.append(name)
    return out
