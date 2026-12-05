#!/bin/sh
cd "$(dirname "$0")" && g++ -O3 -march=native -std=c++17 -pthread -static -o h5 h5.cpp
