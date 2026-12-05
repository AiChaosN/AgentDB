#!/bin/sh
cd "$(dirname "$0")" && g++ -O3 -march=native -std=c++17 -pthread -o q06 q06.cpp
