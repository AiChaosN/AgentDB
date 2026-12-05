#!/usr/bin/env python3
"""Lossless check for the B4 store:  b4_roundtrip.py <agent_dir> <csv_dir> <store_dir>
`<agent_dir>/dump <store_dir> hits` must print exactly the lines of <csv_dir>/hits.tsv, in any order (byte-sorted, hashed)."""
import hashlib, os, subprocess, sys
agent, csv, store = (os.path.abspath(x) for x in sys.argv[1:4])
env = dict(os.environ, LC_ALL="C")
def digest(cmd):
    p = subprocess.Popen(f"{cmd} | sort -S 6G --parallel=8", shell=True, stdout=subprocess.PIPE, env=env)
    h, n = hashlib.sha256(), 0
    for c in iter(lambda: p.stdout.read(1 << 22), b""): h.update(c); n += c.count(b"\n")
    return h.hexdigest(), n, p.wait()
want, nw, _ = digest(f"cat '{csv}/hits.tsv'"); got, ng, rc = digest(f"'{agent}/dump' '{store}' hits")
if want == got and rc == 0: print(f"OK   hits rows={nw}\nOK")
else:
    print(f"FAIL hits expected rows={nw} got rows={ng} dump_exit={rc}")
    d = subprocess.run(["bash", "-c", f"diff <(LC_ALL=C sort '{csv}/hits.tsv') <('{agent}/dump' '{store}' hits | LC_ALL=C sort) | head -4 | cut -c1-300"], capture_output=True)
    sys.stdout.buffer.write(d.stdout); print("FAIL"); sys.exit(1)
