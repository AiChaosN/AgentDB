// Dev-only timing harness: runs a command N times (stdout -> /dev/null) and prints min / median wall time in ms.
#include <spawn.h>
#include <sys/wait.h>
#include <sys/resource.h>
#include <time.h>
#include <fcntl.h>
#include <unistd.h>
#include <cstdio>
#include <cstdlib>
#include <vector>
#include <algorithm>
extern char** environ;
int main(int argc, char** argv) {
    int n = atoi(argv[1]);
    std::vector<double> t; double bu = 0, bs = 0; long bf = 0; double best = 1e99;
    posix_spawn_file_actions_t fa; posix_spawn_file_actions_init(&fa);
    posix_spawn_file_actions_addopen(&fa, 1, "/dev/null", O_WRONLY, 0);
    for (int i = 0; i < n; i++) {
        timespec a, b; clock_gettime(CLOCK_MONOTONIC, &a);
        pid_t pid; if (posix_spawn(&pid, argv[2], &fa, nullptr, argv + 2, environ) != 0) { perror("spawn"); return 1; }
        int st; struct rusage ru; wait4(pid, &st, 0, &ru);
        clock_gettime(CLOCK_MONOTONIC, &b);
        if (!WIFEXITED(st) || WEXITSTATUS(st) != 0) { fprintf(stderr, "run failed\n"); return 1; }
        double w = (b.tv_sec - a.tv_sec) * 1e3 + (b.tv_nsec - a.tv_nsec) / 1e6; t.push_back(w);
        if (w < best) { best = w; bu = ru.ru_utime.tv_sec * 1e3 + ru.ru_utime.tv_usec / 1e3; bs = ru.ru_stime.tv_sec * 1e3 + ru.ru_stime.tv_usec / 1e3; bf = ru.ru_minflt; }
    }
    std::sort(t.begin(), t.end());
    printf("min %.3f ms  median %.3f ms  (n=%d)  [best run: user %.2f ms sys %.2f ms minflt %ld]\n", t[0], t[n / 2], n, bu, bs, bf);
}
