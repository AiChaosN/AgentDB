#!/bin/sh
# Builds ./q06 (static: no dynamic-loader work at start-up; the whole run is well under a millisecond).
set -e
cd "$(dirname "$0")"
g++ -O3 -march=native -std=c++17 -pthread -static -fno-exceptions -fno-rtti -Wall -Wextra -o q06 q06.cpp
