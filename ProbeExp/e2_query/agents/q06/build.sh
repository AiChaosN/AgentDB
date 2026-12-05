#!/bin/sh
set -e
cd "$(dirname "$0")"
g++ -O3 -march=native -std=c++17 -pthread -static -o q06 q06.cpp
