#!/bin/sh
# Builds ./q01 (system g++ 11.4). -static: no dynamic loader / libstdc++ relocation at start-up.
set -e
cd "$(dirname "$0")"
g++ -O3 -march=native -std=c++17 -pthread -static -o q01 q01.cpp
