#!/bin/sh
set -e
cd "$(dirname "$0")"
# -static: avoids ~0.4 ms of dynamic loading of libstdc++ at process start.
g++ -O3 -march=native -std=c++17 -pthread -static -Wall -Wextra -o h2 h2.cpp
