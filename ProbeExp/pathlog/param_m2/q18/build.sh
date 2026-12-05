#!/bin/bash
# Builds ./q18 with the system g++ (11.4): C++17 standard library + POSIX + intrinsics, no PGO, no third-party code.
# -static saves ~0.12 ms of dynamic-loader work per process start; falls back to a dynamic link if static
# libraries are not installed.  Extra flags can be appended, e.g. ./build.sh -DTIMING (phase timings on stderr).
set -e
cd "$(dirname "$0")"
FLAGS="-O3 -march=native -std=c++17 -pthread -fno-plt"
g++ $FLAGS -static -o q18 q18.cpp "$@" 2>/dev/null || g++ $FLAGS -o q18 q18.cpp "$@"
