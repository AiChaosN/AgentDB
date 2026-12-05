#!/bin/sh
set -e
cd "$(dirname "$0")"
g++ -O3 -march=native -std=c++17 -pthread -static -Wall -Wextra -o q03 q03.cpp
