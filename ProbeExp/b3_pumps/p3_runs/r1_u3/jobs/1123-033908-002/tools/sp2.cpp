#include <pthread.h>
#include <sys/mman.h>
#include <cstdio>
#include <cstdlib>
#include <atomic>
// mode 0 default; 1 small stack no guard; 3 user stacks from one mmap; all detached, main waits on counter
static std::atomic<int> started{0};
static void* fn(void*) { started.fetch_add(1); return nullptr; }
int main(int argc, char** argv) {
    int T = atoi(argv[1]), mode = atoi(argv[2]);
    const size_t SS = 1 << 16;
    char* region = nullptr;
    if (mode == 3) region = (char*)mmap(nullptr, SS * T, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    for (int t = 1; t < T; t++) {
        pthread_attr_t at; pthread_attr_init(&at);
        if (mode == 1) { pthread_attr_setstacksize(&at, SS); pthread_attr_setguardsize(&at, 0); }
        if (mode == 3) pthread_attr_setstack(&at, region + SS * t, SS);
        pthread_attr_setdetachstate(&at, PTHREAD_CREATE_DETACHED);
        pthread_t id; pthread_create(&id, &at, fn, nullptr);
    }
    while (started.load() < T - 1) ;
    return 0;
}
