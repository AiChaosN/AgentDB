#!/bin/sh
# Static linking saves ~0.35 ms of dynamic-loader time per run.
cd "$(dirname "$0")" && g++ -O3 -march=native -std=c++17 -pthread -static -o u1 u1.cpp
