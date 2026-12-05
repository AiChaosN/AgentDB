#!/bin/bash
# Builds ./load and ./dump (system g++ 11.4, C++17, no third-party code).
set -e
cd "$(dirname "$0")"
FLAGS="-O3 -march=native -std=c++17 -pthread -Wall -Wno-misleading-indentation"
g++ $FLAGS -o load load.cpp
g++ $FLAGS -o dump dump.cpp
