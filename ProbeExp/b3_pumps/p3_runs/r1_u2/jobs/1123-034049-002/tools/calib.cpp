#include <time.h>
#include <cstdio>
#include <cstdint>
int main() { timespec a, b; clock_gettime(CLOCK_MONOTONIC, &a); uint64_t x = 1; for (uint64_t i = 0; i < 200000000; i++) { x = x * 3 + i; asm volatile("" : "+r"(x)); } clock_gettime(CLOCK_MONOTONIC, &b);
 double ns = (b.tv_sec - a.tv_sec) * 1e9 + (b.tv_nsec - a.tv_nsec); printf("%.3f ns/iter (imul+add chain ~4 cycles) => ~%.2f GHz  %lu\n", ns / 2e8, 4 / (ns / 2e8), x); }
