#!/bin/bash
set -e
cd "$(dirname "$0")"
g++ -O3 -march=native -std=c++17 -pthread -static -Wall -Wno-unused-function -o u3 u3.cpp
