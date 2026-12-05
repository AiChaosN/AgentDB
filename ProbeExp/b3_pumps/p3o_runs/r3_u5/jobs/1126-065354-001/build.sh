#!/bin/sh
g++ -O3 -march=native -std=c++17 -pthread -I/path/to/AgentDB/ProbeExp/b3_pumps/published -o query query.cpp
