// bench: run a command N times (fork/exec, stdout->/dev/null), print min and median wall ms
#include <sys/wait.h>
#include <unistd.h>
#include <fcntl.h>
#include <time.h>
#include <cstdio>
#include <cstdlib>
#include <vector>
#include <algorithm>
int main(int argc, char** argv) {
    int n = atoi(argv[1]);
    std::vector<double> t;
    for (int k = 0; k < n; k++) {
        timespec a, b; clock_gettime(CLOCK_MONOTONIC, &a);
        pid_t p = fork();
        if (!p) { int fd = open("/dev/null", O_WRONLY); dup2(fd, 1); dup2(fd, 2); execv(argv[2], argv + 2); _exit(127); }
        int st; waitpid(p, &st, 0);
        clock_gettime(CLOCK_MONOTONIC, &b);
        t.push_back((b.tv_sec - a.tv_sec) * 1e3 + (b.tv_nsec - a.tv_nsec) / 1e6);
    }
    std::sort(t.begin(), t.end());
    printf("min %.3f  med %.3f ms\n", t[0], t[n / 2]);
}
