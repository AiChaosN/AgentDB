#!/bin/bash
# correctness sweep: ./tests.sh <binary>
S=/path/to/AgentDB/ProbeExp/b3_pumps/stores/agent_s1
B=${1:-./query}
fail=0; mkdir -p scratch
while read -r p; do
  for t in 1 32; do
    $B $S $t $p > scratch/out_$$.txt 2>/dev/null || echo "exit code $? for $p"
    r=$(python3 check.py scratch/out_$$.txt $p | head -1)
    case "$r" in EXACT*) ;; *) echo "$B t=$t [$p]: $r"; fail=1;; esac
  done
done <<'P'
R 2025-03-01 2025-09-01
I 2024-01-01 2026-01-01
F 2024-06-15 2024-07-02
M 2023-01-01 2027-01-01
X 2024-01-01 2026-01-01
R 2025-09-01 2025-03-01
R 2025-12-31 2026-01-01
R 2024-01-01 2024-01-02
M 1990-01-01 2024-01-01
I 2024-02-29 2024-03-01
F 2024-01-31 2025-12-31
R 2025-12-31 2099-01-01
P
for p in "'' 2024-01-01 2026-01-01" "RR 2024-01-01 2026-01-01" "r 2024-01-01 2026-01-01"; do eval "$B $S 4 $p" > scratch/out_$$.txt 2>/dev/null; eval "python3 check.py scratch/out_$$.txt $p" | grep -q EXACT || { echo "FAIL [$p]"; fail=1; }; done
rm -f scratch/out_$$.txt
echo "done $B fail=$fail"
