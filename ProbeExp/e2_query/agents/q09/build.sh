#!/bin/sh
# Builds ./q09 (TPC-H Q9 on an AgentDB store). store.h = e1_ingest/published/store.h + lazy column mapping.
# -static: no dynamic loader work at exec (~0.35 ms of the ~1.2 ms total at 32 threads).
set -e
cd "$(dirname "$0")"
g++ -O3 -march=native -std=c++17 -pthread -static -I. -o q09 q09.cpp
