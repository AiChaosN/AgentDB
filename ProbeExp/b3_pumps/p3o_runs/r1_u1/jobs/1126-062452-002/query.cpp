#include "mini_open.h"
#include <cstdio>
#include <cstring>
#include <algorithm>
#include <unordered_map>
#include <map>
#include <thread>
#include <pthread.h>
#include <type_traits>
#include <immintrin.h>
#include <chrono>
using namespace agentdb;

#ifndef MINROWS
#define MINROWS 262144
#endif
#ifndef BRANCHY_SEL
#define BRANCHY_SEL 0.07
#endif
struct Agg { int64_t cnt = 0, pw = 0, fl = 0; };

static bool parse_date(const char* s, int64_t& d) {
    int y, m, dd; char c1, c2;
    if (sscanf(s, "%d%c%d%c%d", &y, &c1, &m, &c2, &dd) != 5 || c1 != '-' || c2 != '-') return false;
    d = days_from_civil(y, m, dd); return true;
}
static bool want(const std::string& t, const std::string& c) {
    if (t == "reading") return c == "r_day" || c == "r_pump" || c == "r_state" || c == "r_flow" || c == "r_power";
    if (t == "pump") return c == "p_id" || c == "p_site";
    if (t == "site") return c == "s_id" || c == "s_region";
    return false;
}
// Thread pool started as a binary tree of pthreads with small stacks (spawning 31 threads with default 8 MB stacks
// from one thread costs ~0.4 ms); every thread first spawns its children, then pulls items from an atomic counter.
struct ParCtx { std::atomic<size_t> next{0}; size_t n; int T; void (*fn)(void*, size_t, int); void* obj; pthread_t th[1024]; };
struct ParArg { ParCtx* c; int id; };
static void par_spawn(ParCtx* c, ParArg* args, int id);
static void* par_main(void* a) {
    ParArg* pa = (ParArg*)a; ParCtx* c = pa->c;
    par_spawn(c, pa - pa->id, pa->id);
    size_t i; while ((i = c->next.fetch_add(1, std::memory_order_relaxed)) < c->n) c->fn(c->obj, i, pa->id);
    for (int ch = 2 * pa->id + 1; ch <= 2 * pa->id + 2 && ch < c->T; ch++) pthread_join(c->th[ch], nullptr);  // own children
    return nullptr;
}
static void par_spawn(ParCtx* c, ParArg* args, int id) {
    for (int ch = 2 * id + 1; ch <= 2 * id + 2 && ch < c->T; ch++) {
        pthread_attr_t at; pthread_attr_init(&at); pthread_attr_setstacksize(&at, 256 * 1024);
        if (pthread_create(&c->th[ch], &at, par_main, &args[ch]) != 0) { fprintf(stderr, "pthread_create failed\n"); _exit(4); }
        pthread_attr_destroy(&at);
    }
}
template <class F> static void run_par(size_t n, int T, F&& f) {
    if (n == 0) return;
    T = std::max(1, std::min(T, 1024));
    if (T == 1) { for (size_t i = 0; i < n; i++) f(i, 0); return; }
    ParCtx c; c.n = n; c.T = T; c.obj = (void*)&f;
    c.fn = [](void* o, size_t i, int tid) { (*(std::remove_reference_t<F>*)o)(i, tid); };
    std::vector<ParArg> args(T);
    for (int t = 0; t < T; t++) args[t] = {&c, t};
    par_main(&args[0]);  // returns after the whole tree has been joined
}

#ifdef __AVX512BW__
template <class T> static inline __m512i load16(const T* p) {
    if constexpr (sizeof(T) == 1) return _mm512_cvtepu8_epi32(_mm_loadu_si128((const __m128i*)p));
    else if constexpr (sizeof(T) == 2) return _mm512_cvtepu16_epi32(_mm256_loadu_si256((const __m256i*)p));
    else return _mm512_loadu_si512((const void*)p);
}
// Rows [b,e) (e-b <= 1024): for rows with state==sb add {1, power, flow} packed as 1 | w<<11 | f<<37 into PK[region].
// Requires stored power/flow < 2^16: 1024 rows => count < 2^11, sums < 2^26.
template <class PT, class WT, class FT>
static inline void kern_avx(uint64_t b, uint64_t e, const uint8_t* stp, uint8_t sb, const PT* pp, const WT* wp, const FT* fp,
                            const uint16_t* pr, uint64_t* PK, uint32_t* gbuf, uint64_t* vbuf) {
    uint32_t n = 0;
    const __m128i vsb = _mm_set1_epi8((char)sb);
    const __m512i one = _mm512_set1_epi64(1), ffff = _mm512_set1_epi32(0xFFFF);
    uint64_t i = b;
    for (; i + 16 <= e; i += 16) {
        __mmask16 k = _mm_cmpeq_epi8_mask(_mm_loadu_si128((const __m128i*)(stp + i)), vsb);
        if (!k) continue;
        __m512i idx = load16(pp + i);
        __m512i g = _mm512_and_si512(_mm512_mask_i32gather_epi32(_mm512_setzero_si512(), k, idx, (const void*)pr, 2), ffff);
        __m512i w = load16(wp + i), f = load16(fp + i);
        __m512i wlo = _mm512_cvtepu32_epi64(_mm512_castsi512_si256(w)), whi = _mm512_cvtepu32_epi64(_mm512_extracti64x4_epi64(w, 1));
        __m512i flo = _mm512_cvtepu32_epi64(_mm512_castsi512_si256(f)), fhi = _mm512_cvtepu32_epi64(_mm512_extracti64x4_epi64(f, 1));
        __m512i vlo = _mm512_or_si512(one, _mm512_or_si512(_mm512_slli_epi64(wlo, 11), _mm512_slli_epi64(flo, 37)));
        __m512i vhi = _mm512_or_si512(one, _mm512_or_si512(_mm512_slli_epi64(whi, 11), _mm512_slli_epi64(fhi, 37)));
        // register compress + full store (compress-to-memory is slow on Zen); buffers have 16 slack entries
        _mm512_storeu_si512((void*)(gbuf + n), _mm512_maskz_compress_epi32(k, g));
        __mmask8 klo = (__mmask8)k, khi = (__mmask8)(k >> 8);
        _mm512_storeu_si512((void*)(vbuf + n), _mm512_maskz_compress_epi64(klo, vlo));
        uint32_t nlo = (uint32_t)__builtin_popcount(klo);
        _mm512_storeu_si512((void*)(vbuf + n + nlo), _mm512_maskz_compress_epi64(khi, vhi));
        n += nlo + (uint32_t)__builtin_popcount(khi);
    }
    for (; i < e; i++) if (stp[i] == sb) {
        gbuf[n] = pr[(uint64_t)pp[i]]; vbuf[n] = 1 | ((uint64_t)wp[i] << 11) | ((uint64_t)fp[i] << 37); n++;
    }
    for (uint32_t j = 0; j < n; j++) PK[gbuf[j]] += vbuf[j];
}
#endif

int main(int argc, char** argv) {
    if (argc < 6) { fprintf(stderr, "usage: query <store> <threads> <state> <d1> <d2>\n"); return 2; }
    int T = std::max(1, atoi(argv[2]));
    std::string state = argv[3];
    int64_t d1, d2;
    if (!parse_date(argv[4], d1) || !parse_date(argv[5], d2)) { fprintf(stderr, "bad date\n"); return 2; }
#ifdef TIMING
    auto T0 = std::chrono::steady_clock::now();
#define TP(lbl) fprintf(stderr, "%s %.3f ms\n", lbl, std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - T0).count())
#else
#define TP(lbl)
#endif
    std::vector<Table> tables;
    mini::open(argv[1], tables, want);
    TP("opened");
    const Table &R = mini::table(tables, "reading"), &P = mini::table(tables, "pump"), &S = mini::table(tables, "site");
    const Column &r_day = R.col("r_day"), &r_pump = R.col("r_pump"), &r_state = R.col("r_state"),
                 &r_flow = R.col("r_flow"), &r_power = R.col("r_power");
    const Column &p_id = P.col("p_id"), &p_site = P.col("p_site"), &s_id = S.col("s_id"), &s_region = S.col("s_region");

    // ---- region ranks per site (works for Dict and Plain) ----
    std::vector<std::string_view> regions;
    std::vector<int32_t> site_reg(S.rows);
    bool rdict = s_region.enc == Enc::Dict;
#ifdef FORCE_PLAIN
    rdict = false;
#endif
    if (rdict) {
        fprintf(stderr, "PATH s_region_dict=fast\n");
        for (uint32_t c = 0; c < s_region.dict_size; c++) regions.emplace_back(s_region.dict_entry(c));
        s_region.visit_codes([&](auto cp) { for (uint64_t i = 0; i < S.rows; i++) site_reg[i] = (int32_t)cp[i]; });
    } else {
        fprintf(stderr, "PATH s_region_dict=general\n");
        std::map<std::string_view, int32_t> m;
        for (uint64_t i = 0; i < S.rows; i++) m.emplace(s_region.str(i), 0);
        for (auto& kv : m) { kv.second = (int32_t)regions.size(); regions.push_back(kv.first); }
        for (uint64_t i = 0; i < S.rows; i++) site_reg[i] = m[s_region.str(i)];
    }
    // ---- site value -> region ----
    std::unordered_map<int64_t, int32_t> site_map;
    bool sdense = s_id.dense;
#ifdef FORCE_NODENSE
    sdense = false;
#endif
    fprintf(stderr, "PATH s_id_dense=%s\n", sdense ? "fast" : "general");
    if (!sdense) for (uint64_t i = 0; i < S.rows; i++) site_map[s_id.get(i)] = site_reg[i];
    auto region_of_site = [&](int64_t sv) -> int32_t {
        if (sdense) { int64_t r = sv - s_id.base; if (r < 0 || (uint64_t)r >= S.rows) return -1; return site_reg[r]; }
        auto it = site_map.find(sv); return it == site_map.end() ? -1 : it->second;
    };
    bool pdense = p_id.dense;
#ifdef FORCE_NODENSE
    pdense = false;
#endif
    fprintf(stderr, "PATH p_id_dense=%s\n", pdense ? "fast" : "general");

    // ---- filters ----
    if (r_state.enc != Enc::Char1) { fprintf(stderr, "ASSUMPTION VIOLATED: r_state not char1\n"); return 3; }
    bool empty = state.size() != 1 || R.rows == 0;
    uint8_t sb = empty ? 0 : (uint8_t)state[0];
    if (!empty && r_state.counts && r_state.counts[sb] == 0) empty = true;
    int64_t lo_d = std::max(d1, r_day.min), hi_d = std::min(d2 - 1, r_day.max); // inclusive
    if (lo_d > hi_d) empty = true;
    bool sorted = r_day.sorted;
#ifdef FORCE_UNSORTED
    sorted = false;
#endif
    fprintf(stderr, "PATH r_day_sorted=%s\n", sorted ? "fast" : "general");
    if (empty) { fflush(stderr); _exit(0); }

    TP("regions");
    uint64_t rb = 0, re = R.rows;
    if (sorted) { rb = r_day.lower_bound_row(lo_d); re = r_day.lower_bound_row(hi_d + 1); }

    // month index per day in [lo_d, hi_d]; month start days
    Ymd y0 = civil_from_days(lo_d), y1 = civil_from_days(hi_d);
    int64_t mbase = (int64_t)y0.y * 12 + (y0.m - 1);
    int64_t nmon = (int64_t)y1.y * 12 + (y1.m - 1) - mbase + 1;
    std::vector<int64_t> mstart(nmon + 1);   // first day of each month (clamped), plus end
    for (int64_t k = 0; k <= nmon; k++) {
        int64_t mm = mbase + k; int64_t yy = mm >= 0 ? mm / 12 : -((-mm + 11) / 12);
        mstart[k] = std::max(lo_d, std::min(hi_d + 1, days_from_civil(yy, (unsigned)(mm - yy * 12 + 1), 1)));
    }

    int64_t nreg = (int64_t)regions.size();
    int64_t ngroups = nreg * nmon;
    bool dense_groups = ngroups * (int64_t)T <= (1LL << 24);
    fprintf(stderr, "PATH dense_groups=%s\n", dense_groups ? "fast" : "general");

    // pump stored value -> region code (array if span small); dummy = nreg for "no parent"
    int64_t pspan = r_pump.max - r_pump.base + 1;
    bool parr = r_pump.enc != Enc::Seq && pspan > 0 && pspan <= (1LL << 26);
    fprintf(stderr, "PATH r_pump_array=%s\n", parr && nreg < 65535 ? "fast" : "general");
    bool fast = sorted && dense_groups && parr && nreg < 65535;
#ifdef FORCE_NOFAST
    fast = false;
#endif
    std::vector<uint16_t> preg16;
    std::vector<int32_t> preg;
    std::vector<int32_t> pump_reg;
    std::unordered_map<int64_t, int32_t> pump_map;
    if (fast && pdense && sdense) {
        // preg16[s] = region of pump with p_id = r_pump.base + s
        preg16.assign(pspan, (uint16_t)nreg);
        int64_t smin = std::max<int64_t>(0, r_pump.min - r_pump.base);
        int64_t off = r_pump.base - p_id.base;  // pump row = s + off
        p_site.visit([&](auto ps) {
            for (int64_t s = smin; s < pspan; s++) {
                int64_t prow = s + off;
                if (prow < 0 || (uint64_t)prow >= P.rows) continue;
                int64_t srow = p_site.base + (int64_t)ps[prow] - s_id.base;
                if (srow >= 0 && (uint64_t)srow < S.rows) preg16[s] = (uint16_t)site_reg[srow];
            }
        });
    } else {
        pump_reg.resize(P.rows);
        for (uint64_t i = 0; i < P.rows; i++) pump_reg[i] = region_of_site(p_site.get(i));
        if (!pdense) for (uint64_t i = 0; i < P.rows; i++) pump_map[p_id.get(i)] = pump_reg[i];
    }
    auto region_of_pump = [&](int64_t pv) -> int32_t {
        if (pdense) { int64_t r = pv - p_id.base; if (r < 0 || (uint64_t)r >= P.rows) return -1; return pump_reg[r]; }
        auto it = pump_map.find(pv); return it == pump_map.end() ? -1 : it->second;
    };
    if (fast && !(pdense && sdense)) {
        preg16.assign(pspan, (uint16_t)nreg);
        for (int64_t s = std::max<int64_t>(0, r_pump.min - r_pump.base); s < pspan; s++) {
            int32_t g = region_of_pump(r_pump.base + s); if (g >= 0) preg16[s] = (uint16_t)g;
        }
    }
    if (!fast && parr) {
        preg.assign(pspan, -1);
        for (int64_t s = std::max<int64_t>(0, r_pump.min - r_pump.base); s < pspan; s++) preg[s] = region_of_pump(r_pump.base + s);
    }

    TP("preg");
    const uint8_t* stp = (const uint8_t*)r_state.data;
    std::atomic<bool> bad{false};
    std::map<int64_t, Agg> res;
    if (fast) {
        // work items: (begin, end, month) with month constant inside each item
        struct Item { uint64_t b, e; int64_t m; };
        uint64_t nrows = re - rb;
        uint64_t CH = std::max<uint64_t>(16384, std::min<uint64_t>(65536, nrows / ((uint64_t)T * 4) + 1));
        CH = (CH + 63) & ~63ULL;
        uint64_t nitems = (nrows + CH - 1) / CH;
        // month of a day in [lo_d, hi_d]: mstart is increasing
        auto month_of = [&](int64_t d) -> int64_t { return (int64_t)(std::upper_bound(mstart.begin(), mstart.end(), d) - mstart.begin()) - 1; };
        // first row in [lo, hi) whose day >= d (rows are sorted by r_day)
        auto lb_in = [&](uint64_t lo, uint64_t hi, int64_t d) -> uint64_t {
            return r_day.visit([&](auto p) -> uint64_t {
                while (lo < hi) { uint64_t mid = lo + (hi - lo) / 2; if (r_day.base + (int64_t)p[mid] < d) lo = mid + 1; else hi = mid; }
                return lo;
            });
        };
        TP("items");
        int TT = (int)std::min<uint64_t>({(uint64_t)T, std::max<uint64_t>(1, nitems), std::max<uint64_t>(1, (nrows + MINROWS - 1) / MINROWS)});
        int64_t stride = nreg + 1;  // slot nreg = pump without parent (FK violation)
        // packed path: power and flow stored values < 2^16 and items <= 65536 rows => per-item sums < 2^32 each
        bool pack = r_power.width <= 2 && r_flow.width <= 2 && r_power.enc == Enc::For && r_flow.enc == Enc::For;
#ifdef FORCE_NOPACK
        pack = false;
#endif
        fprintf(stderr, "PATH narrow_values=%s\n", pack ? "fast" : "general");
        double sel = (double)r_state.counts[sb] / (double)R.rows;
        bool branchy = sel < BRANCHY_SEL;
#ifdef __AVX512BW__
        bool avx = pack && nreg <= 256 && pspan + 2 <= (1LL << 31);
        if (avx) preg16.push_back(0);  // padding: the 32-bit gather of the last uint16 entry reads 2 more bytes
#ifdef NOAVX
        avx = false;
#endif
#endif
        std::vector<std::vector<Agg>> acc(TT);
        std::vector<std::vector<uint64_t>> lpk(TT), lcn(TT);
        TP("setup");
        auto seg = [&](const Item& I, int tid) {
            if (acc[tid].empty()) { acc[tid].resize(nmon * stride); lpk[tid].assign(nreg + 1, 0); lcn[tid].assign(nreg + 1, 0); }
            Agg* A = acc[tid].data() + I.m * stride;
#ifdef POP
            {
                auto pop = [&](const void* base, int w) {
                    uintptr_t a = (uintptr_t)base + I.b * w, z = (uintptr_t)base + I.e * w;
                    a &= ~(uintptr_t)4095; z = (z + 4095) & ~(uintptr_t)4095;
                    madvise((void*)a, z - a, 22 /*MADV_POPULATE_READ*/);
                };
                pop(stp, 1); pop(r_pump.data, r_pump.width); pop(r_power.data, r_power.width); pop(r_flow.data, r_flow.width);
            }
#endif
            const uint16_t* pr = preg16.data();
            uint64_t* PK = lpk[tid].data(); uint64_t* CN = lcn[tid].data();
            r_pump.visit([&](auto pp) { r_power.visit([&](auto wp) { r_flow.visit([&](auto fp) {
#ifdef __AVX512BW__
                using PT = std::remove_cv_t<std::remove_reference_t<decltype(pp[0])>>;
                using WT = std::remove_cv_t<std::remove_reference_t<decltype(wp[0])>>;
                using FT = std::remove_cv_t<std::remove_reference_t<decltype(fp[0])>>;
                constexpr bool okp = std::is_pointer<decltype(pp)>::value && (sizeof(PT) <= 4);
                constexpr bool okw = std::is_pointer<decltype(wp)>::value && (sizeof(WT) <= 2);
                constexpr bool okf = std::is_pointer<decltype(fp)>::value && (sizeof(FT) <= 2);
                if constexpr (okp && okw && okf) {
                    if (avx) {
                        uint32_t gbuf[1024 + 16]; uint64_t vbuf[1024 + 16];
                        for (uint64_t bb = I.b; bb < I.e; bb += 1024) {
                            kern_avx(bb, std::min(I.e, bb + 1024), stp, sb, pp, wp, fp, pr, PK, gbuf, vbuf);
                            for (int64_t g = 0; g <= nreg; g++) {
                                uint64_t v = PK[g]; if (!v) continue;
                                A[g].cnt += (int64_t)(v & 0x7FF); A[g].pw += (int64_t)((v >> 11) & 0x3FFFFFF); A[g].fl += (int64_t)(v >> 37);
                                PK[g] = 0;
                            }
                        }
                        return;
                    }
                }
#endif
                if (pack) {
                    if (branchy) {
                        for (uint64_t i = I.b; i < I.e; i++) {
                            if (stp[i] != sb) continue;
                            uint16_t g = pr[(uint64_t)pp[i]];
                            CN[g]++; PK[g] += (uint64_t)wp[i] | ((uint64_t)fp[i] << 32);
                        }
                    } else {
                        for (uint64_t i = I.b; i < I.e; i++) {
                            uint16_t g = pr[(uint64_t)pp[i]];
                            uint64_t m = stp[i] == sb;
                            CN[g] += m; PK[g] += ((uint64_t)wp[i] | ((uint64_t)fp[i] << 32)) & (0 - m);
                        }
                    }
                    for (int64_t g = 0; g <= nreg; g++) {
                        A[g].cnt += (int64_t)CN[g]; A[g].pw += (int64_t)(PK[g] & 0xFFFFFFFFULL); A[g].fl += (int64_t)(PK[g] >> 32);
                        CN[g] = 0; PK[g] = 0;
                    }
                } else {
                    for (uint64_t i = I.b; i < I.e; i++) {
                        if (stp[i] != sb) continue;
                        Agg& a = A[pr[(uint64_t)pp[i]]];
                        a.cnt++; a.pw += (int64_t)wp[i]; a.fl += (int64_t)fp[i];
                    }
                }
            }); }); });
        };
        auto body = [&](size_t it, int tid) {
            uint64_t b = rb + it * CH, e = std::min(re, b + CH);
            int64_t mlast = month_of(r_day.get(e - 1));
            while (b < e) {
                int64_t m = month_of(r_day.get(b));
                uint64_t me = m == mlast ? e : lb_in(b, e, mstart[m + 1]);
                seg(Item{b, me, m}, tid);
                b = me;
            }
        };
#ifdef TIMING
        for (int rep = 0; rep < 3; rep++) { auto t0 = std::chrono::steady_clock::now();
#endif
        run_par(nitems, TT, body);
#ifdef TIMING
        fprintf(stderr, "scan %.3f ms\n", std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count()); }
#endif
        for (int t = 0; t < TT; t++) {
            if (acc[t].empty()) continue;
            for (int64_t m = 0; m < nmon; m++) for (int64_t g = 0; g < nreg; g++) {
                const Agg& s = acc[t][m * stride + g];
                if (!s.cnt) continue;
                Agg& a = res[g * nmon + m]; a.cnt += s.cnt; a.pw += s.pw; a.fl += s.fl;
            }
        }
        for (int t = 0; t < TT; t++) for (int64_t m = 0; m < nmon && !acc[t].empty(); m++)
            if (acc[t][m * stride + nreg].cnt) bad = true;  // never happens under the FK contract
    } else {
        // ---------------- general path ----------------
        std::vector<int32_t> mon_of(hi_d - lo_d + 1);
        for (int64_t k = 0; k < nmon; k++) for (int64_t d = mstart[k]; d < mstart[k + 1]; d++) mon_of[d - lo_d] = (int32_t)k;
        uint64_t nrows = re - rb;
        const uint64_t CH = 65536;
        uint64_t nch = (nrows + CH - 1) / CH;
        int TT = (int)std::min<uint64_t>(T, std::max<uint64_t>(1, nch));
        std::vector<std::vector<Agg>> dag(dense_groups ? TT : 0);
        std::vector<std::unordered_map<int64_t, Agg>> hag(dense_groups ? 0 : TT);
        int64_t dmin_s = lo_d - r_day.base, dmax_s = hi_d - r_day.base;
        run_par(nch, TT, [&](size_t c, int tid) {
            uint64_t b = rb + c * CH, e = std::min(re, b + CH);
            Agg* A = nullptr;
            if (dense_groups) { if (dag[tid].empty()) dag[tid].resize(ngroups); A = dag[tid].data(); }
            r_day.visit([&](auto dp) { r_pump.visit([&](auto pp) { r_power.visit([&](auto wp) { r_flow.visit([&](auto fp) {
                for (uint64_t i = b; i < e; i++) {
                    if (stp[i] != sb) continue;
                    int64_t ds = (int64_t)dp[i];
                    if (ds < dmin_s || ds > dmax_s) continue;
                    int32_t g;
                    if (parr) g = preg[(int64_t)pp[i]]; else g = region_of_pump(r_pump.base + (int64_t)pp[i]);
                    if (g < 0) { bad = true; continue; }
                    int64_t key = (int64_t)g * nmon + mon_of[ds - dmin_s];
                    Agg& a = dense_groups ? A[key] : hag[tid][key];
                    a.cnt++; a.pw += (int64_t)wp[i]; a.fl += (int64_t)fp[i];
                } }); }); }); });
        });
        if (dense_groups) {
            for (auto& v : dag) if (!v.empty()) for (int64_t k = 0; k < ngroups; k++) if (v[k].cnt) {
                Agg& a = res[k]; a.cnt += v[k].cnt; a.pw += v[k].pw; a.fl += v[k].fl; }
        } else {
            for (auto& h : hag) for (auto& kv : h) { Agg& a = res[kv.first]; a.cnt += kv.second.cnt; a.pw += kv.second.pw; a.fl += kv.second.fl; }
        }
    }
    if (bad) { fprintf(stderr, "ASSUMPTION VIOLATED: foreign key without parent\n"); return 3; }

    TP("scanned");
    std::string out;
    char buf[64];
    for (auto& kv : res) {
        int64_t g = kv.first / nmon, mi = kv.first % nmon + mbase;
        const Agg& a = kv.second;
        __int128 pw = (__int128)a.pw + (__int128)r_power.base * a.cnt;
        out += regions[g]; out += '|';
        int64_t yy = mi >= 0 ? mi / 12 : -((-mi + 11) / 12); int64_t mm = mi - yy * 12 + 1;
        out += std::to_string(yy); out += '|'; out += std::to_string(mm); out += '|';
        out += std::to_string(a.cnt); out += '|';
        { __int128 v = pw; bool neg = v < 0; if (neg) v = -v; char t[48]; int n = 0;
          do { t[n++] = char('0' + (int)(v % 10)); v /= 10; } while (v);
          if (neg) out += '-'; while (n) out += t[--n]; }
        out += '|';
        __int128 fl = (__int128)a.fl + (__int128)r_flow.base * a.cnt;
        double avg = (double)fl / ((double)a.cnt * 100.0);
        snprintf(buf, sizeof buf, "%.17g", avg); out += buf; out += '\n';
    }
    fwrite(out.data(), 1, out.size(), stdout);
    fflush(stdout); fflush(stderr);
    _exit(0);
}
