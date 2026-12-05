#include <pthread.h>
#include <atomic>
#include <cstdlib>
#include <cstdio>
#include <unistd.h>
static int T, F, mode;
static std::atomic<int> arrived{0};
static pthread_attr_t attr;
static void* work(void* a);
static void spawn_children(long tid) {
    if (mode == 0) { if (tid == 0) for (long t = 1; t < T; t++) { pthread_t th; pthread_create(&th, &attr, work, (void*)t); } return; }
    for (long c = tid * F + 1; c <= tid * F + F && c < T; c++) { pthread_t th; pthread_create(&th, &attr, work, (void*)c); }
}
static void* work(void* a) { long tid = (long)a; spawn_children(tid); arrived.fetch_add(1); return nullptr; }
int main(int argc, char** argv) {
    T = atoi(argv[1]); F = atoi(argv[2]); mode = atoi(argv[3]); size_t st = atol(argv[4]);
    pthread_attr_init(&attr); if (st) pthread_attr_setstacksize(&attr, st);
    pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
    spawn_children(0); arrived.fetch_add(1);
    while (arrived.load() < T) __builtin_ia32_pause();
    printf("x\n"); fflush(stdout); _exit(0);
}
