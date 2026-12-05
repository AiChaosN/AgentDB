#!/bin/bash
# Round-2 official E2 timing (stores built by campaign_e1.sh).
cd "$(dirname "$0")/.."
set -x
python3 bench/e2_bench.py --dataset sf3  --threads 32 --reps 5 --systems duck_native,duck_parquet_snappy,duck_parquet_zstd,agent_store,agent_csv --out results/e2_sf3_t32.json
python3 bench/e2_bench.py --dataset sf10 --threads 32 --reps 5 --systems duck_native,duck_parquet_snappy,agent_store --out results/e2_sf10_t32.json
python3 bench/e2_bench.py --dataset sf3  --threads 1  --reps 5 --systems duck_native,duck_parquet_snappy,agent_store --out results/e2_sf3_t1.json
python3 bench/e2_bench.py --dataset sf10 --threads 8  --reps 5 --systems duck_native,duck_parquet_snappy,agent_store --out results/e2_sf10_t8.json
