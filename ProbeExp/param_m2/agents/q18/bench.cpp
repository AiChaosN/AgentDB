// bench.cpp -- measurement helper only (not part of the query program):
//   ./bench <runs> <cmd> [args...]   -> min / median / mean wall time (ms) of fork+exec .. exit, stdout -> /dev/null
#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <vector>
#include <fcntl.h>
#include <spawn.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>
extern char** environ;
int main(int argc, char** argv) {
    int runs = atoi(argv[1]);
    std::vector<double> t;
    posix_spawn_file_actions_t fa; posix_spawn_file_actions_init(&fa);
    posix_spawn_file_actions_addopen(&fa, 1, "/dev/null", O_WRONLY, 0);
    for (int i = 0; i < runs; i++) {
        timespec a, b; clock_gettime(CLOCK_MONOTONIC, &a);
        pid_t pid; if (posix_spawn(&pid, argv[2], &fa, nullptr, argv + 2, environ) != 0) { perror("spawn"); return 1; }
        int st; waitpid(pid, &st, 0);
        clock_gettime(CLOCK_MONOTONIC, &b);
        if (!WIFEXITED(st) || WEXITSTATUS(st) != 0) { fprintf(stderr, "run failed (status %d)\n", st); return 1; }
        t.push_back((b.tv_sec - a.tv_sec) * 1e3 + (b.tv_nsec - a.tv_nsec) * 1e-6);
    }
    std::sort(t.begin(), t.end());
    double s = 0; for (double x : t) s += x;
    printf("min %.3f  med %.3f  mean %.3f ms  (%d runs)\n", t[0], t[t.size() / 2], s / t.size(), runs);
}
