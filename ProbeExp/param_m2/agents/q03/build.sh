#!/bin/sh
# Builds ./q03 with the system g++ (11.4).
# -static: the whole query takes 0.1-2 ms, and a dynamically linked C++ binary spends ~0.35 ms in the loader.
set -e
cd "$(dirname "$0")"
g++ -O3 -march=native -std=c++17 -pthread -static -o q03 q03.cpp
