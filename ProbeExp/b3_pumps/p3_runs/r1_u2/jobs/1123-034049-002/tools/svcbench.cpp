#include "/path/to/AgentDB/ProbeExp/b3_pumps/published/store.h"
#include <immintrin.h>
#include <time.h>
using namespace agentdb;
static double now() { timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec * 1e3 + t.tv_nsec / 1e6; }
int main(int, char** argv) {
    Store st = Store::open(argv[1]);
    const Table& V = st.table("service");
    const uint8_t* kc = (const uint8_t*)V.col("v_kind").data; const uint32_t* vc = (const uint32_t*)V.col("v_cost").data;
    const uint16_t* vp = (const uint16_t*)V.col("v_pump").data;
    uint8_t* servk = (uint8_t*)calloc(65536, 1);
    int code = (int)V.col("v_kind").find_code("REPAIR"); uint32_t lo = 200001;
    for (int rep = 0; rep < 4; rep++) {
        double a = now();
        size_t n = 0;
        for (uint64_t i = 0; i < V.rows; i++) if (kc[i] == code && vc[i] >= lo) { servk[vp[i] - 1] = 1; n++; }
        double b = now();
        const __m512i vkc = _mm512_set1_epi32(code), vlo = _mm512_set1_epi32((int)lo), voff = _mm512_set1_epi32(1);
        alignas(64) uint32_t ib[16]; size_t n2 = 0;
        for (uint64_t i = 0; i + 16 <= V.rows; i += 16) {
            __mmask16 m = _mm512_cmpeq_epi32_mask(_mm512_cvtepu8_epi32(_mm_loadu_si128((const __m128i*)(kc + i))), vkc);
            m = _mm512_mask_cmpge_epu32_mask(m, _mm512_loadu_si512(vc + i), vlo);
            if (!m) continue;
            _mm512_store_si512(ib, _mm512_sub_epi32(_mm512_cvtepu16_epi32(_mm256_loadu_si256((const __m256i*)(vp + i))), voff));
            while (m) { unsigned t = __builtin_ctz(m); m &= m - 1; servk[ib[t]] = 1; n2++; }
        }
        double c = now();
        printf("scalar %.3f ms (%zu)  simd %.3f ms (%zu)\n", b - a, n, c - b, n2);
    }
}
