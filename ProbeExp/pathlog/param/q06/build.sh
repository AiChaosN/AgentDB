#!/bin/sh
# Static link: saves ~130 us of dynamic loading per run (libstdc++/libm/libgcc_s).
cd "$(dirname "$0")" && g++ -O3 -march=native -std=c++17 -pthread -static -Wall -o q06 q06.cpp
