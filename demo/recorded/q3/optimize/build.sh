#!/bin/bash
set -e
cd "$(dirname "$0")"
F="-O3 -march=native -std=c++17 -pthread -Wall -Wextra -fno-exceptions -fno-rtti -o query query.cpp"
# A static binary skips the dynamic loader (about 0.35 ms per run); fall back to a normal link if it is unavailable.
g++ $F -static -no-pie || g++ $F
