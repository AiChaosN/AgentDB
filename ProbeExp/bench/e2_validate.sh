#!/bin/bash
# e2_validate.sh qNN [threads...]  — run an E2 program on every unseen store, check against DuckDB (no timing)
X=$(cd "$(dirname "$0")/.." && pwd); P=$(cd "$X/../pilot" && pwd)
q=$1; shift; TH=${@:-1 32}
for ds in sf1 sf1_shuf sf3 sf10; do
  for t in $TH; do
    out=$(mktemp); "$X/${E2DIR:-e2_query}/agents/$q/$q" "$X/stores/agent_$ds" $t > $out 2>/tmp/e2v_err_$$; rc=$?
    v=$(python3 $P/bench/check.py $q $P/data/$ds $out 2>&1 | head -1)
    echo "$q $ds t=$t exit=$rc  $v  $(head -c 200 /tmp/e2v_err_$$)"; rm -f $out /tmp/e2v_err_$$
  done
done
