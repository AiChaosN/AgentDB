// microbench: mode 0 mmap+touch, 1 mmap+MADV_POPULATE_READ per chunk, 2 pread chunks, 3 mmap aligned 2MB
#include <immintrin.h>
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <vector>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#ifndef MADV_POPULATE_READ
#define MADV_POPULATE_READ 22
#endif
static const char* D;
static void* mapf(const char* rel, size_t& n, int mode) {
    std::string p = std::string(D) + "/" + rel;
    int fd = open(p.c_str(), O_RDONLY); struct stat st; fstat(fd, &st); n = st.st_size;
    void* r;
    if (mode == 3) {
        size_t A = 2u << 20; char* res = (char*)mmap(nullptr, n + A, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        char* al = (char*)(((uintptr_t)res + A - 1) & ~(uintptr_t)(A - 1));
        r = mmap(al, n, PROT_READ, MAP_SHARED | MAP_FIXED, fd, 0);
    } else r = mmap(nullptr, n, PROT_READ, MAP_SHARED | (mode == 4 ? MAP_POPULATE : 0), fd, 0);
    close(fd); return r;
}
int main(int argc, char** argv) {
    D = argv[1]; int T = atoi(argv[2]); int mode = atoi(argv[3]);
    size_t n1, n2, n3;
    const uint8_t* st = nullptr; const uint16_t* pw = nullptr; const uint16_t* pu = nullptr;
    int fs = -1, fp = -1, fu = -1;
    if (mode == 2) {
        fs = open((std::string(D) + "/reading/r_state.data").c_str(), O_RDONLY);
        fp = open((std::string(D) + "/reading/r_power.data").c_str(), O_RDONLY);
        fu = open((std::string(D) + "/reading/r_pump.data").c_str(), O_RDONLY);
        struct stat s; fstat(fs, &s); n1 = s.st_size;
    } else {
        st = (const uint8_t*)mapf("reading/r_state.data", n1, mode);
        pw = (const uint16_t*)mapf("reading/r_power.data", n2, mode);
        pu = (const uint16_t*)mapf("reading/r_pump.data", n3, mode);
    }
    size_t rows = n1; const size_t CH = atoi(argv[4]);
    size_t nch = (rows + CH - 1) / CH;
    std::atomic<size_t> next{0};
    std::vector<uint64_t> tot(T * 8);
    auto work = [&](int tid) {
        if (mode == 5) { auto pop = [](const void* p, size_t len) { uintptr_t a = (uintptr_t)p & ~4095ul; uintptr_t z = ((uintptr_t)p + len + 4095) & ~4095ul; madvise((void*)a, z - a, MADV_POPULATE_READ); };
            size_t lo = rows * tid / T, hi = rows * (tid + 1) / T; pop(st + lo, hi - lo); pop(pw + lo, 2 * (hi - lo)); pop(pu + lo, 2 * (hi - lo)); }
        std::vector<uint32_t> cnt(65536);
        uint8_t* bs = nullptr; uint16_t* bp = nullptr; uint16_t* bu = nullptr;
        if (mode == 2) { bs = (uint8_t*)aligned_alloc(64, CH); bp = (uint16_t*)aligned_alloc(64, CH * 2); bu = (uint16_t*)aligned_alloc(64, CH * 2); }
        size_t c; uint64_t h = 0;
        while ((c = next.fetch_add(1)) < nch) {
            size_t b = c * CH, e = std::min(rows, b + CH);
            const uint8_t* S; const uint16_t* P; const uint16_t* U;
            if (mode == 2) {
                pread(fs, bs, e - b, b); pread(fp, bp, (e - b) * 2, b * 2); pread(fu, bu, (e - b) * 2, b * 2);
                S = bs - b; P = bp - b; U = bu - b;
            } else {
                if (mode == 1) {
                    auto pop = [](const void* p, size_t len) { uintptr_t a = (uintptr_t)p & ~4095ul; uintptr_t z = ((uintptr_t)p + len + 4095) & ~4095ul; madvise((void*)a, z - a, MADV_POPULATE_READ); };
                    pop(st + b, e - b); pop(pw + b, (e - b) * 2); pop(pu + b, (e - b) * 2);
                }
                S = st; P = pw; U = pu;
            }
            size_t i = b;
            const __m512i vs = _mm512_set1_epi8('R'), vz = _mm512_setzero_si512();
            for (; i + 64 <= e; i += 64) {
                uint64_t ms = _mm512_cmpeq_epi8_mask(_mm512_loadu_si512(S + i), vs);
                uint64_t m0 = _mm512_cmpeq_epi16_mask(_mm512_loadu_si512(P + i), vz);
                uint64_t m1 = _mm512_cmpeq_epi16_mask(_mm512_loadu_si512(P + i + 32), vz);
                uint64_t m = ms & (m0 | (m1 << 32));
                while (m) { cnt[U[i + __builtin_ctzll(m)]]++; h++; m &= m - 1; }
            }
            for (; i < e; i++) if (S[i] == 'R' && P[i] == 0) { cnt[U[i]]++; h++; }
        }
        tot[tid * 8] = h;
    };
    std::vector<std::thread> th;
    for (int t = 1; t < T; t++) th.emplace_back(work, t);
    work(0);
    for (auto& x : th) x.join();
    uint64_t s = 0; for (int t = 0; t < T; t++) s += tot[t * 8];
    printf("%lu\n", s);
}
