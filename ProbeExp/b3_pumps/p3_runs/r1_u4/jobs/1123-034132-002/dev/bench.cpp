// bench: run a command N times (stdout/stderr -> /dev/null), print min and median wall ms
#include <spawn.h>
#include <sys/wait.h>
#include <fcntl.h>
#include <time.h>
#include <cstdio>
#include <cstdlib>
#include <vector>
#include <algorithm>
extern char** environ;
int main(int argc, char** argv) {
    int n = atoi(argv[1]);
    std::vector<double> t;
    posix_spawn_file_actions_t fa; posix_spawn_file_actions_init(&fa);
    posix_spawn_file_actions_addopen(&fa, 1, "/dev/null", O_WRONLY, 0);
    posix_spawn_file_actions_addopen(&fa, 2, "/dev/null", O_WRONLY, 0);
    for (int i = 0; i < n; i++) {
        timespec a, b; clock_gettime(CLOCK_MONOTONIC, &a);
        pid_t pid; if (posix_spawn(&pid, argv[2], &fa, nullptr, argv + 2, environ)) { perror("spawn"); return 1; }
        int st; waitpid(pid, &st, 0);
        clock_gettime(CLOCK_MONOTONIC, &b);
        if (!WIFEXITED(st) || WEXITSTATUS(st)) { fprintf(stderr, "exit status %d\n", st); return 1; }
        t.push_back((b.tv_sec - a.tv_sec) * 1e3 + (b.tv_nsec - a.tv_nsec) / 1e6);
    }
    std::sort(t.begin(), t.end());
    printf("min %.3f ms  med %.3f ms\n", t[0], t[t.size() / 2]);
}
