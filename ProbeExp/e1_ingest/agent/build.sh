#!/bin/sh
# Builds ./load and ./dump (g++ 11.4, C++17, standard library + POSIX only).
set -e
cd "$(dirname "$0")"
CXX=${CXX:-g++}
FLAGS="-O3 -march=native -std=c++17 -pthread -Wall -Wno-unused-function"
rm -f load dump
$CXX $FLAGS -o load load.cpp & p1=$!
$CXX $FLAGS -o dump dump.cpp & p2=$!
wait $p1
wait $p2
