#!/bin/sh
# Builds ./q09 with the system g++ (11.4). No PGO, no third-party code (store.h is the published reader header).
# -static: removes ~0.4 ms of dynamic-loader work per process; falls back to a dynamic binary if libc.a is missing.
cd "$(dirname "$0")" || exit 1
FLAGS="-O3 -march=native -std=c++17 -pthread"
g++ $FLAGS -static -o q09 q09.cpp 2>/dev/null || g++ $FLAGS -o q09 q09.cpp
