#!/usr/bin/env python3
"""Lossless check of an E1 store:  e1_roundtrip.py <agent_dir> <csv_dir> <store_dir> [table ...]
For every table, `<agent_dir>/dump <store_dir> <table>` must print exactly the lines of <csv_dir>/<table>.tbl,
in any order (compared as multisets: both sides are byte-sorted, then hashed).  Prints OK or the first mismatch."""
import hashlib, os, subprocess, sys

TABLES = ["region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem"]
ENV = dict(os.environ, LC_ALL="C")


def sorted_digest(cmd):
    """sha256 and line count of the byte-sorted output of a shell command."""
    p = subprocess.Popen(f"{cmd} | sort -S 6G --parallel=8", shell=True, stdout=subprocess.PIPE, env=ENV)
    h, n = hashlib.sha256(), 0
    for chunk in iter(lambda: p.stdout.read(1 << 22), b""):
        h.update(chunk); n += chunk.count(b"\n")
    rc = p.wait()
    return h.hexdigest(), n, rc


def first_diff(agent_dir, csv_dir, store_dir, t):
    cmd = (f"diff <(LC_ALL=C sort '{csv_dir}/{t}.tbl') <('{agent_dir}/dump' '{store_dir}' {t} | LC_ALL=C sort) | head -6")
    return subprocess.run(["bash", "-c", cmd], capture_output=True, text=True).stdout


def main():
    agent_dir, csv_dir, store_dir = (os.path.abspath(x) for x in sys.argv[1:4])
    tables = sys.argv[4:] or TABLES
    bad = 0
    for t in tables:
        want, nw, _ = sorted_digest(f"cat '{csv_dir}/{t}.tbl'")
        got, ng, rc = sorted_digest(f"'{agent_dir}/dump' '{store_dir}' {t}")
        if want == got and rc == 0:
            print(f"OK   {t:9s} rows={nw}")
        else:
            bad += 1
            print(f"FAIL {t:9s} expected rows={nw} got rows={ng} dump_exit={rc}")
            print(first_diff(agent_dir, csv_dir, store_dir, t), end="")
    print("OK" if bad == 0 else f"FAIL ({bad} tables)")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
