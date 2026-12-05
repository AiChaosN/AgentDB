#!/bin/bash
# Round-2 official E1 timing. Keeps the stores (E2 uses them).
cd "$(dirname "$0")/.."
set -x
python3 bench/e1_bench.py --dataset sf10 --threads 32 --reps 3 --keep --out results/e1_sf10_t32.json
python3 bench/e1_bench.py --dataset sf3  --threads 32 --reps 3 --keep --out results/e1_sf3_t32.json
python3 bench/e1_bench.py --dataset sf1  --threads 1  --reps 3 --keep --out results/e1_sf1_t1.json
python3 bench/e1_bench.py --dataset sf1  --threads 32 --reps 3 --keep --out results/e1_sf1_t32.json
