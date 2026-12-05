#!/bin/bash
# run_tests.sh: apply each test batch to a fresh copy of its base store and run the acceptance check.
P=/path/to/AgentDB; M=$P/ProbeExp/maint; A=$(cd "$(dirname "$0")" && pwd); B=$A/work/batches
T=${THREADS:-32}
run() {  # name base_store batch_dir after_csv
    rm -rf $A/work/t_$1; cp -r $2 $A/work/t_$1
    out=$(ADB_NOSYNC=1 $A/apply $A/work/t_$1 $3 $T 2>&1 | tail -1)
    res=$(python3 $M/check_apply.py $A/work/t_$1 $4 | tr '\n' ' ' | cut -c1-300)
    echo "$1: $res | $out"
    rm -rf $A/work/t_$1
}
S=$P/ProbeExp/stores/agent_sf1
run dev_b1 $S $M/data/dev_b1/batch $M/data/dev_b1/after/csv
run dev_b2 $S $M/data/dev_b2/batch $M/data/dev_b2/after/csv
for b in s7 s12345 x99 insonly delonly empty; do run $b $S $B/$b/batch $B/$b/after/csv; done
# chained on the store after dev_b2 (extreme values present)
rm -rf $A/work/base_b2; cp -r $S $A/work/base_b2; ADB_NOSYNC=1 $A/apply $A/work/base_b2 $M/data/dev_b2/batch $T 2>/dev/null
for b in chain5 undo_b2; do run $b $A/work/base_b2 $B/$b/batch $B/$b/after/csv; done
