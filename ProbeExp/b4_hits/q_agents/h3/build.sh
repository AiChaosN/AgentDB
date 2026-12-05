#!/bin/sh
# Builds ./h3 (static: avoids ~0.4 ms of dynamic loading per run).
cd "$(dirname "$0")" && g++ -O3 -march=native -std=c++17 -pthread -static -Wall -Wno-unused-result -o h3 h3.cpp
