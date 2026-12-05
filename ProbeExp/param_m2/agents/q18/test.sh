#!/bin/bash
# correctness sweep against the oracle: ./test.sh [binary] [threads...]
P=/path/to/AgentDB
S=$P/ProbeExp/stores/agent_sf1
BIN=${1:-./q18}; shift
THREADS=${@:-1 32}
TMP=$(mktemp -d)
PARAMS="300 263.37 287.5 291.25 296 305.5 12.34 77.7 123.45 222.22 278.9 281 283 286 288 292 294 298 301 303 307 309 311 315 320 330 340 349.99 0 -1 -0.01 0.99 1 1.00 49.99 50 50.01 100 150 199.5 200 250 250.5 299.99 300.00 300.01 312 313 318 322 323 326.99 327 327.01 350 400 1000 9999999999999.99 -9999999999999.99 314.15 7 +5 5. .5 300.005 1e2"
fail=0; n=0
for p in $PARAMS; do
  for t in $THREADS; do
    $BIN $S $t $p > $TMP/out.txt 2>$TMP/err.txt; rc=$?
    v=$(python3 $P/ProbeExp/param/check.py q18 $P/pilot/data/sf1 $TMP/out.txt $p 2>&1 | tail -1)
    n=$((n+1))
    case "$v" in EXACT*) [ $rc -eq 0 ] || { echo "rc=$rc p=$p t=$t"; fail=$((fail+1)); } ;; *) echo "p=$p t=$t rc=$rc: $v"; fail=$((fail+1));; esac
  done
done
echo "runs=$n failures=$fail"
rm -rf $TMP
