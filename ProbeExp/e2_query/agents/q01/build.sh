#!/bin/sh
# Builds ./q01. -static: saves ~0.35 ms of dynamic loading per run (measured).
set -e
cd "$(dirname "$0")"
g++ -O3 -march=native -std=c++17 -pthread -static -o q01 q01.cpp
