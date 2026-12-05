#include <pthread.h>
#include <cstdio>
#include <cstdlib>
#include <atomic>
#include <vector>
// mode 0: std-like sequential pthread_create; mode 1: small stack, no guard; mode 2: tree spawn small stack
static int T, mode; static std::atomic<int> started{0};
static pthread_attr_t at;
static pthread_t ids[256];
static void* fn(void* a) {
    long id = (long)a;
    if (mode == 2) { // tree: thread id spawns 2id+1 .. and 2id+2
        for (long c = 2 * id + 1; c <= 2 * id + 2 && c < T; c++) pthread_create(&ids[c], &at, fn, (void*)c);
    }
    started++;
    return nullptr;
}
int main(int argc, char** argv) {
    T = atoi(argv[1]); mode = atoi(argv[2]);
    pthread_attr_init(&at);
    if (mode >= 1) { pthread_attr_setstacksize(&at, 1 << 16); pthread_attr_setguardsize(&at, 0); }
    if (mode == 2) { fn((void*)0); while (started.load() < T) ; return 0; }
    for (long t = 1; t < T; t++) pthread_create(&ids[t], mode ? &at : nullptr, fn, (void*)t);
    for (long t = 1; t < T; t++) pthread_join(ids[t], nullptr);
    return 0;
}
