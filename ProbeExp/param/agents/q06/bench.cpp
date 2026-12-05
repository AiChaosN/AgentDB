// bench <reps> <prog> args... : min / median wall time of fork+exec+wait in microseconds
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <vector>
#include <fcntl.h>
#include <sys/wait.h>
#include <unistd.h>
int main(int argc, char** argv) {
    int reps = atoi(argv[1]);
    std::vector<double> t;
    for (int r = 0; r < reps; r++) {
        auto a = std::chrono::steady_clock::now();
        pid_t p = fork();
        if (p == 0) { int fd = open("/dev/null", O_WRONLY); dup2(fd, 1); dup2(fd, 2); execv(argv[2], argv + 2); _exit(127); }
        int st; waitpid(p, &st, 0);
        auto b = std::chrono::steady_clock::now();
        t.push_back(std::chrono::duration<double, std::micro>(b - a).count());
    }
    std::sort(t.begin(), t.end());
    printf("min %.0f us  med %.0f us\n", t[0], t[t.size() / 2]);
}
