#!/bin/sh
# Builds ./u2 with the system g++ 11.4.  store.h is included from the published directory.
# -static: avoids ~0.4 ms of dynamic loading/relocation at process start.
set -e
cd "$(dirname "$0")"
g++ -O3 -march=native -std=c++17 -pthread -static -Wall -Wextra -Wno-unused-parameter \
    -I/path/to/AgentDB/ProbeExp/b3_pumps/published \
    -o u2 u2.cpp
