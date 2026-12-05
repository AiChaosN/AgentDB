// bench.cpp -- wall-clock of whole processes: ./bench <runs> <cmd> [args...]  (stdout of the child -> /dev/null)
#include <spawn.h>
#include <sys/wait.h>
#include <fcntl.h>
#include <time.h>
#include <cstdio>
#include <cstdlib>
#include <vector>
#include <algorithm>
extern char** environ;
static double now() { timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec * 1e3 + t.tv_nsec * 1e-6; }
int main(int argc, char** argv) {
    int runs = atoi(argv[1]);
    std::vector<double> v;
    posix_spawn_file_actions_t fa; posix_spawn_file_actions_init(&fa);
    posix_spawn_file_actions_addopen(&fa, 1, "/dev/null", O_WRONLY, 0);
    for (int i = 0; i < runs; i++) {
        double a = now(); pid_t pid;
        if (posix_spawn(&pid, argv[2], &fa, nullptr, argv + 2, environ) != 0) { perror("spawn"); return 1; }
        int st; waitpid(pid, &st, 0);
        double b = now();
        if (!WIFEXITED(st) || WEXITSTATUS(st) != 0) { fprintf(stderr, "child failed\n"); return 1; }
        v.push_back(b - a);
    }
    std::sort(v.begin(), v.end());
    printf("min %.3f  med %.3f  p90 %.3f ms (n=%d)\n", v[0], v[v.size() / 2], v[v.size() * 9 / 10], runs);
}
