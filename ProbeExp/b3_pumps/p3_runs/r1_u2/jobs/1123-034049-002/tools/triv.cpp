#include <thread>
#include <vector>
#include <cstdlib>
#include <cstdio>
int main(int argc, char** argv) {
    int T = argc > 1 ? atoi(argv[1]) : 0;
    std::vector<std::thread> th;
    for (int t = 1; t < T; t++) th.emplace_back([] {});
    for (auto& x : th) x.join();
    printf("x\n");
}
