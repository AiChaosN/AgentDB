// sync_probe <dir> <iters>: cost of one durable commit on this device, by write size and by how the file is used.
//   prealloc+fdatasync : pwrite N bytes into a fully allocated, already-synced file, then fdatasync  (agent WAL pattern)
//   mmap+fdatasync     : store N bytes into a MAP_SHARED mapping of such a file, then fdatasync       (agent WAL, exactly)
//   append+fdatasync   : append N bytes to a growing file, then fdatasync                              (file size changes)
//   append+fsync       : append N bytes to a growing file, then fsync
#define _GNU_SOURCE
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <time.h>
#include <unistd.h>
static double now(void) { struct timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec + t.tv_nsec * 1e-9; }
int main(int argc, char** argv) {
    const char* dir = argv[1]; int iters = atoi(argv[2]);
    size_t sizes[] = {128, 4096, 32768};
    char path[4096]; static char buf[32768]; memset(buf, 'x', sizeof buf);
    const size_t PRE = 64u << 20;
    for (int mode = 0; mode < 6; mode++) {
        const char* name[] = {"prealloc+fdatasync", "mmap+fdatasync", "append+fdatasync", "append+fsync", "prealloc+fsync",
                              "append 6x4120+fsync"};
        for (int s = 0; s < 3; s++) {
            size_t n = sizes[s];
            snprintf(path, sizeof path, "%s/sync_probe_%d_%d.tmp", dir, mode, s);
            int fd = open(path, O_RDWR | O_CREAT | O_TRUNC, 0644); if (fd < 0) { perror("open"); return 1; }
            char* map = NULL;
            if (mode == 5 && s > 0) { close(fd); unlink(path); continue; }
            if (mode < 2 || mode == 4) {                     // allocate and write every block once, then sync everything
                char* z = calloc(1, 1 << 20);
                for (size_t o = 0; o < PRE; o += 1 << 20) if (pwrite(fd, z, 1 << 20, o) < 0) { perror("pwrite"); return 1; }
                free(z); fsync(fd);
                if (mode == 1) map = mmap(NULL, PRE, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
            } else fsync(fd);
            double t0 = now(); size_t off = 0;
            for (int i = 0; i < iters; i++) {
                if (mode == 5) { for (int k = 0; k < 6; k++) { if (pwrite(fd, buf, 4120, off) < 0) return 1; off += 4120; } n = 0; }
                else if (mode == 0 || mode == 4) { if (pwrite(fd, buf, n, off) < 0) return 1; }
                else if (mode == 1) memcpy(map + off, buf, n);
                else { if (write(fd, buf, n) < 0) return 1; }
                off += n;
                if (mode >= 3) fsync(fd); else fdatasync(fd);
            }
            double dt = now() - t0;
            printf("%-20s %6zu B/commit  %7.3f ms/commit  %6.0f commits/s\n", name[mode], n, dt / iters * 1e3, iters / dt);
            fflush(stdout);
            if (map) munmap(map, PRE);
            close(fd); unlink(path);
        }
    }
    return 0;
}
