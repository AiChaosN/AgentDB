#include <sys/mman.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>
#include <time.h>
#include <cstdio>
#include <cstdlib>
static double now() { timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec * 1e3 + t.tv_nsec / 1e6; }
int main(int argc, char** argv) {
    int mode = atoi(argv[2]);
    int fd = open(argv[1], O_RDONLY); struct stat st; fstat(fd, &st); size_t n = st.st_size;
    double t0 = now();
    const char* p = (const char*)mmap(nullptr, n, PROT_READ, MAP_SHARED | (mode == 1 ? MAP_POPULATE : 0), fd, 0);
    double t1 = now();
    if (mode == 2) printf("rc=%d ", madvise((void*)p, n, 22));
    if (mode == 3) madvise((void*)p, n, MADV_SEQUENTIAL);
    if (mode == 4) madvise((void*)p, n, MADV_HUGEPAGE);
    double t2 = now();
    long s = 0; for (size_t i = 0; i < n; i += 4096) s += p[i];
    double t3 = now();
    long s2 = 0; for (size_t i = 0; i < n; i += 64) s2 += p[i];
    double t4 = now();
    printf("mode %d size %.1fMB mmap %.3f madv %.3f touch %.3f (%.2f us/64KB) rescan %.3f %ld\n", mode, n/1e6, t1-t0, t2-t1, t3-t2, (t3-t2)*1e3/(n/65536.0), t4-t3, s+s2);
}
