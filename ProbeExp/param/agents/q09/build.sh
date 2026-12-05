#!/bin/sh
cd "$(dirname "$0")" && g++ -O3 -march=native -std=c++17 -pthread -Wall -static -o q09 q09.cpp
