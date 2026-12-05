// LD_PRELOAD library that simulates a power cut for a process that makes its commits durable with fdatasync/fsync.
//   POWERLOSS_AT=N        cut the power right after the N-th sync of the file named POWERLOSS_FILE (default "wal") returns
//   POWERLOSS_SHADOW=dir  directory that holds what is on the "disk": the caller fills it with the durable state before the
//                         run; every file is copied there again at the moment it is synced.
// At the cut the process ends with _exit(137); nothing that was not synced reaches the shadow directory.
#define _GNU_SOURCE
#include <dlfcn.h>
#include <fcntl.h>
#include <libgen.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
static long nsync;
static void snapshot(int fd) {
    char link[64], path[4096], dst[8192]; snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    ssize_t n = readlink(link, path, sizeof path - 1); if (n <= 0) return; path[n] = 0;
    const char* sh = getenv("POWERLOSS_SHADOW"); if (!sh) return;
    snprintf(dst, sizeof dst, "%s/%s", sh, basename(path));
    int in = open(path, O_RDONLY), out = open(dst, O_WRONLY | O_CREAT | O_TRUNC, 0644); if (in < 0 || out < 0) return;
    static char buf[1 << 20]; ssize_t r;
    while ((r = read(in, buf, sizeof buf)) > 0) { ssize_t w = 0; while (w < r) { ssize_t k = write(out, buf + w, r - w); if (k <= 0) break; w += k; } }
    close(in); close(out);
}
static int is_target(int fd) {
    char link[64], path[4096]; snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    ssize_t n = readlink(link, path, sizeof path - 1); if (n <= 0) return 0; path[n] = 0;
    const char* t = getenv("POWERLOSS_FILE"); if (!t) t = "wal";
    return strcmp(basename(path), t) == 0;
}
static int do_sync(int fd, const char* name) {
    int (*real)(int) = dlsym(RTLD_NEXT, name);
    int r = real(fd);
    const char* at = getenv("POWERLOSS_AT");
    if (is_target(fd)) {
        nsync++;
        if (at && nsync == atol(at)) { snapshot(fd); void (*ex)(int) = dlsym(RTLD_NEXT, "_exit"); ex(137); }
    } else snapshot(fd);            // another file became durable (checkpoint)
    return r;
}
int fdatasync(int fd) { return do_sync(fd, "fdatasync"); }
int fsync(int fd) { return do_sync(fd, "fsync"); }
