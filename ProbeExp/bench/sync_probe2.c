// sync_probe2 <dir> <iters>: which part of SQLite's WAL commit pattern makes fsync slow on this device?
// every variant appends ~24.7 KB per commit to a growing file, then fsync
#define _GNU_SOURCE
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
static double now(void) { struct timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec + t.tv_nsec * 1e-9; }
int main(int argc, char** argv) {
    int iters = atoi(argv[2]); static char buf[65536]; memset(buf, 'x', sizeof buf); char path[4096];
    struct { const char* name; int k; size_t n; int dsync; } v[] = {
        {"6 x 4120 B (WAL frames), fsync", 6, 4120, 0}, {"6 x 4096 B (block aligned), fsync", 6, 4096, 0},
        {"1 x 24720 B (unaligned, one write), fsync", 1, 24720, 0}, {"1 x 24576 B (aligned, one write), fsync", 1, 24576, 0},
        {"6 x 4120 B, fdatasync", 6, 4120, 1}};
    for (int round = 0; round < 2; round++)
    for (int i = 0; i < 5; i++) {
        snprintf(path, sizeof path, "%s/p2_%d.tmp", argv[1], i);
        int fd = open(path, O_RDWR | O_CREAT | O_TRUNC, 0644); fsync(fd);
        double t0 = now(); off_t off = 0;
        for (int it = 0; it < iters; it++) {
            for (int k = 0; k < v[i].k; k++) { if (pwrite(fd, buf, v[i].n, off) < 0) return 1; off += v[i].n; }
            if (v[i].dsync) fdatasync(fd); else fsync(fd);
        }
        printf("round %d  %-44s %7.2f ms/commit\n", round, v[i].name, (now() - t0) / iters * 1e3); fflush(stdout);
        close(fd); unlink(path);
    }
    return 0;
}
