#!/bin/bash
# Builds ./load and ./dump (system g++ 11.4, C++17, no third-party code).
set -euo pipefail
cd "$(dirname "$0")"
FLAGS="-O3 -march=native -std=c++17 -pthread -Wall -Wno-unused-function"
g++ $FLAGS -o load load.cpp &
g++ $FLAGS -o dump dump.cpp &
wait %1 && wait %2
