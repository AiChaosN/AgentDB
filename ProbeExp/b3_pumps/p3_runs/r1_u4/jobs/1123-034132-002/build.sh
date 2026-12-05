#!/bin/sh
set -e
cd "$(dirname "$0")"
# -static: no dynamic loader / libstdc++ relocation at start-up (~0.4 ms of a ~1 ms query)
g++ -O3 -march=native -std=c++17 -pthread -static -o query query.cpp
