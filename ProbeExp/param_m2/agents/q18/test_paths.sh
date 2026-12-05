#!/bin/bash
# forced-path test builds (general paths, route G only, route P first) against the oracle on a reduced parameter set
P=/path/to/AgentDB
S=$P/ProbeExp/stores/agent_sf1
TMP=$(mktemp -d); fail=0; n=0
for fp in 1 2 3 4; do
  [ -x ./q18_fp$fp ] || g++ -O3 -march=native -std=c++17 -pthread -static -fno-plt -DFORCE_PATH=$fp -o q18_fp$fp q18.cpp
  for p in 300 -1 0.5 150 250 285 290 313 350; do
    for t in 1 32; do
      ./q18_fp$fp $S $t $p > $TMP/out.txt 2>$TMP/err.txt; rc=$?
      v=$(python3 $P/ProbeExp/param/check.py q18 $P/pilot/data/sf1 $TMP/out.txt $p 2>&1 | tail -1); n=$((n+1))
      case "$v" in EXACT*) [ $rc -eq 0 ] || { echo "rc=$rc fp=$fp p=$p t=$t"; fail=$((fail+1)); } ;; *) echo "fp=$fp p=$p t=$t rc=$rc: $v"; fail=$((fail+1));; esac
    done
  done
done
echo "forced-path runs=$n failures=$fail"; rm -rf $TMP
