#!/bin/sh
# Builds ./apply (g++ 11.4, C++17, standard library + POSIX + intrinsics; store.h from the storage agent).
set -e
cd "$(dirname "$0")"
CXX=${CXX:-g++}
$CXX -O3 -march=native -std=c++17 -pthread -Wall -Wno-unused-function -o apply apply.cpp
