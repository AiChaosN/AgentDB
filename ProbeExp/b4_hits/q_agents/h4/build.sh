#!/bin/sh
# Builds ./h4 (system g++ 11.4). Static link avoids dynamic-loader start-up cost.
set -e
cd "$(dirname "$0")"
g++ -O3 -march=native -std=c++17 -pthread -static -ffunction-sections -fdata-sections -Wl,--gc-sections -s -o h4 h4.cpp
