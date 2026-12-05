#!/bin/bash
# usage: ./test.sh            -- checks ./q09 (1 thread) against the oracle for many parameter values, then compares
#                                every other build / thread count byte-for-byte with that verified output
P=/path/to/AgentDB
S=$P/ProbeExp/stores/agent_sf1
PARAMS=${PARAMS:-"green e a zzzz gre n lavender greenx x ue nk yb ya ea ds nb kl wg eal ueal abcdefghijklmnopqrst g o rosy mon ond dl an Green q blanched chocolate ee oo ll lemon lemo emon w z"}
BINS=${BINS:-"./q09 var/q09_FORCE_GENERAL var/q09_FORCE_GEN var/q09_FORCE_NOU var/q09_SCALAR_FILTER var/q09_FORCE_LROUTE var/q09_FORCE_GENERIC_MATCH var/q09_noavx512"}
THREADS=${THREADS:-"1 2 5 32"}
fail=0; n=0
mkdir -p tmp var
# test builds: each forces one of the fallback paths of q09.cpp
for v in FORCE_GENERAL FORCE_GEN FORCE_NOU SCALAR_FILTER FORCE_LROUTE FORCE_GENERIC_MATCH; do
  [ -x var/q09_$v ] || g++ -O3 -march=native -std=c++17 -pthread -static -D$v -o var/q09_$v q09.cpp || exit 1
done
[ -x var/q09_noavx512 ] || g++ -O3 -march=x86-64-v3 -std=c++17 -pthread -static -o var/q09_noavx512 q09.cpp || exit 1
for p in $PARAMS; do
  ./q09 $S 1 "$p" > tmp/ref.txt 2> tmp/err.txt; rc=$?
  v=$(python3 $P/ProbeExp/param/check.py q09 $P/pilot/data/sf1 tmp/ref.txt "$p" 2>&1)
  case "$v" in EXACT*) ;; *) fail=1;; esac
  [ $rc -ne 0 ] && fail=1
  [ -s tmp/err.txt ] && { fail=1; echo "stderr not empty for $p"; }
  line="$p: rc=$rc $v |"
  for b in $BINS; do for t in $THREADS; do
    $b $S $t "$p" > tmp/out.txt 2> tmp/err.txt; rc=$?
    n=$((n+1))
    if [ $rc -ne 0 ] || ! cmp -s tmp/out.txt tmp/ref.txt || [ -s tmp/err.txt ]; then fail=1; line="$line MISMATCH($b,t=$t,rc=$rc)"; fi
  done; done
  echo "$line"
done
echo "runs=$n FAIL_ANY=$fail"
