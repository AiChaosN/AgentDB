#!/bin/bash
# Test data for the P3 programs, created after they were frozen: generate, load with the storage agent's loader,
# check that the store is lossless.   ./build_test.sh [variant ...]
cd "$(dirname "$0")"
for v in ${@:-tiny single noservice sparse wide strings fresh}; do
  rm -rf test/data/$v test/stores/$v; mkdir -p test/data test/stores
  python3 gen_test.py $v test/data/$v || { echo "GEN FAILED $v"; continue; }
  t0=$(date +%s.%N)
  ./e1_agent/load test/data/$v/csv test/stores/$v 32 > test/stores/$v.load.log 2>&1; rc=$?
  echo "$v: load exit $rc in $(python3 -c "import time,sys; print(round(time.time()-float('$t0'),1))") s; store $(du -sh test/stores/$v 2>/dev/null | cut -f1)"
  [ $rc -ne 0 ] && { tail -3 test/stores/$v.load.log; continue; }
  python3 ../bench/e1_roundtrip.py e1_agent test/data/$v/csv test/stores/$v site pump reading service 2>&1 | tail -5
  grep -c "" test/stores/$v/meta.txt > /dev/null 2>&1 && grep -E "^table|name=(s_id|p_id|r_id|r_day|r_state|p_model|r_note) " test/stores/$v/meta.txt | cut -c1-150
done
