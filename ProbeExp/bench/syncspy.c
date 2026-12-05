// LD_PRELOAD library: counts and times the durability system calls of a process, prints a summary at exit (to fd 2).
//   LD_PRELOAD=./syncspy.so SYNCSPY_OUT=/path/file ./program ...
#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>
static double now(void) { struct timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec + t.tv_nsec * 1e-9; }
static long n_fsync, n_fdatasync, n_msync, n_pwrite, n_write; static double t_fsync, t_fdatasync, t_msync; static long long b_pwrite, b_write;
static int (*r_fsync)(int), (*r_fdatasync)(int), (*r_msync)(void*, size_t, int);
static ssize_t (*r_pwrite)(int, const void*, size_t, off_t), (*r_pwrite64)(int, const void*, size_t, off_t), (*r_write)(int, const void*, size_t);
int fsync(int fd) { if (!r_fsync) r_fsync = dlsym(RTLD_NEXT, "fsync"); double t = now(); int r = r_fsync(fd); t_fsync += now() - t; n_fsync++; return r; }
int fdatasync(int fd) { if (!r_fdatasync) r_fdatasync = dlsym(RTLD_NEXT, "fdatasync"); double t = now(); int r = r_fdatasync(fd); t_fdatasync += now() - t; n_fdatasync++; return r; }
int msync(void* a, size_t l, int f) { if (!r_msync) r_msync = dlsym(RTLD_NEXT, "msync"); double t = now(); int r = r_msync(a, l, f); t_msync += now() - t; n_msync++; return r; }
ssize_t pwrite(int fd, const void* b, size_t n, off_t o) { if (!r_pwrite) r_pwrite = dlsym(RTLD_NEXT, "pwrite"); n_pwrite++; b_pwrite += n; return r_pwrite(fd, b, n, o); }
ssize_t pwrite64(int fd, const void* b, size_t n, off_t o) { if (!r_pwrite64) r_pwrite64 = dlsym(RTLD_NEXT, "pwrite64"); n_pwrite++; b_pwrite += n; return r_pwrite64(fd, b, n, o); }
ssize_t write(int fd, const void* b, size_t n) { if (!r_write) r_write = dlsym(RTLD_NEXT, "write"); if (fd > 2) { n_write++; b_write += n; } return r_write(fd, b, n); }
static void report(void);
void _exit(int c) { report(); void (*r)(int) = dlsym(RTLD_NEXT, "_exit"); r(c); __builtin_unreachable(); }
void _Exit(int c) { report(); void (*r)(int) = dlsym(RTLD_NEXT, "_Exit"); r(c); __builtin_unreachable(); }
static int reported;
__attribute__((destructor)) static void report(void) {
    if (reported) return; reported = 1;
    const char* p = getenv("SYNCSPY_OUT"); FILE* f = p ? fopen(p, "w") : stderr; if (!f) return;
    fprintf(f, "{\"fsync\": %ld, \"fsync_s\": %.4f, \"fdatasync\": %ld, \"fdatasync_s\": %.4f, \"msync\": %ld, \"msync_s\": %.4f, "
               "\"pwrite\": %ld, \"pwrite_bytes\": %lld, \"write\": %ld, \"write_bytes\": %lld}\n",
            n_fsync, t_fsync, n_fdatasync, t_fdatasync, n_msync, t_msync, n_pwrite, b_pwrite, n_write, b_write);
    if (p) fclose(f);
}
