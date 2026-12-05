// bench: run a command N times (stdout -> /dev/null), print min / median wall time in microseconds.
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
    int n = atoi(argv[1]);
    std::vector<double> t;
    posix_spawn_file_actions_t fa; posix_spawn_file_actions_init(&fa);
    posix_spawn_file_actions_addopen(&fa, 1, "/dev/null", O_WRONLY, 0);
    for (int i = 0; i < n; i++) {
        timespec a, b; clock_gettime(CLOCK_MONOTONIC, &a);
        pid_t pid; if (posix_spawn(&pid, argv[2], &fa, nullptr, argv + 2, environ) != 0) { perror("spawn"); return 1; }
        int st; waitpid(pid, &st, 0);
        clock_gettime(CLOCK_MONOTONIC, &b);
        if (!WIFEXITED(st) || WEXITSTATUS(st) != 0) { fprintf(stderr, "command failed\n"); return 1; }
        t.push_back((b.tv_sec - a.tv_sec) * 1e6 + (b.tv_nsec - a.tv_nsec) * 1e-3);
    }
    std::sort(t.begin(), t.end());
    printf("min %8.1f  med %8.1f us\n", t[0], t[n / 2]);
}
