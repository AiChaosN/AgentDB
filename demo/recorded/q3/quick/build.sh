#!/bin/bash
set -e
cd "$(dirname "$0")"
g++ -O3 -march=native -std=c++17 -pthread -Wall -Wextra -o query query.cpp
