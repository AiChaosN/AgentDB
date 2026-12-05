#!/bin/sh
cd "$(dirname "$0")" && g++ -O3 -march=native -std=c++17 -pthread -I. -static -o query query.cpp
