// U4: per pump of site $1 and day in [$2,$3): count, avg(r_flow), max(r_pressure), sum(r_power); ORDER BY p_id, r_day.
// Stage `optimize`. Lean reader (only the needed column files are mapped), per-block MADV_POPULATE_READ,
// AVX-512 perfect-hash membership test on r_pump, parallel aggregation and parallel output formatting.
#include <immintrin.h>
#include <pthread.h>
#include <sched.h>
#include <fcntl.h>
#include <malloc.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <string_view>
#include <vector>

#ifndef MADV_POPULATE_READ
#define MADV_POPULATE_READ 22
#endif

#include <time.h>
static double nowus(){ timespec t; clock_gettime(CLOCK_MONOTONIC,&t); return t.tv_sec*1e6+t.tv_nsec/1e3; }
static double T0=nowus(); static double tA,tB,tC,tD;
namespace {

[[noreturn]] void die(int code, const char* msg) {
    fprintf(stderr, "%s\n", msg);
    fflush(stderr);
    _exit(code);
}

// ---------------- date / number helpers (same algorithms as store.h) ----------------
constexpr int64_t days_from_civil(int64_t y, unsigned m, unsigned d) {
    y -= m <= 2;
    const int64_t era = (y >= 0 ? y : y - 399) / 400;
    const unsigned yoe = (unsigned)(y - era * 400);
    const unsigned doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
    const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    return era * 146097 + (int64_t)doe - 719468;
}
inline char* format_date(int64_t z, char* o) {
    z += 719468;
    const int64_t era = (z >= 0 ? z : z - 146096) / 146097;
    const unsigned doe = (unsigned)(z - era * 146097);
    const unsigned yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    const int64_t y0 = (int64_t)yoe + era * 400;
    const unsigned doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    const unsigned mp = (5 * doy + 2) / 153;
    const unsigned d = doy - (153 * mp + 2) / 5 + 1;
    const unsigned m = mp + (mp < 10 ? 3 : -9);
    unsigned y = (unsigned)(y0 + (m <= 2));
    o[0] = char('0' + y / 1000); o[1] = char('0' + y / 100 % 10); o[2] = char('0' + y / 10 % 10);
    o[3] = char('0' + y % 10); o[4] = '-'; o[5] = char('0' + m / 10); o[6] = char('0' + m % 10);
    o[7] = '-'; o[8] = char('0' + d / 10); o[9] = char('0' + d % 10);
    return o + 10;
}
inline char* format_int(int64_t v, char* o) {
    uint64_t u = v < 0 ? (uint64_t)0 - (uint64_t)v : (uint64_t)v;
    if (v < 0) *o++ = '-';
    char tmp[24]; int n = 0;
    do { tmp[n++] = char('0' + u % 10); u /= 10; } while (u);
    while (n) *o++ = tmp[--n];
    return o;
}
inline char* format_decimal(int64_t cents, char* o) {
    uint64_t u = cents < 0 ? (uint64_t)0 - (uint64_t)cents : (uint64_t)cents;
    if (cents < 0) *o++ = '-';
    o = format_int((int64_t)(u / 100), o);
    unsigned f = (unsigned)(u % 100);
    o[0] = '.'; o[1] = char('0' + f / 10); o[2] = char('0' + f % 10);
    return o + 3;
}
bool parse_date(const char* s, int64_t& out) {
    if (strlen(s) != 10 || s[4] != '-' || s[7] != '-') return false;
    for (int i : {0, 1, 2, 3, 5, 6, 8, 9}) if (s[i] < '0' || s[i] > '9') return false;
    out = days_from_civil((s[0] - '0') * 1000 + (s[1] - '0') * 100 + (s[2] - '0') * 10 + (s[3] - '0'),
                          (unsigned)((s[5] - '0') * 10 + (s[6] - '0')), (unsigned)((s[8] - '0') * 10 + (s[9] - '0')));
    return true;
}

// ---------------- minimal store reader (format: CATALOG.md §2, §4.1, §4.2) ----------------
enum { E_SEQ = 0, E_FOR = 1, E_OTHER = 2 };
struct Col {
    bool found = false;
    int enc = E_OTHER, width = 0;
    int64_t base = 0, min = 0, max = 0;
    bool sorted = false;
    std::string kind;
    const uint8_t* data = nullptr;
    size_t len = 0;
    const int64_t* zmap = nullptr;
    size_t zlen = 0;
};
struct Tab {
    bool found = false;
    uint64_t rows = 0, block_rows = 65536, nblocks = 0;
};

const uint8_t* map_file(const std::string& path, size_t& len) {
    len = 0;
    int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) die(2, ("cannot open " + path).c_str());
    struct stat st;
    if (fstat(fd, &st) != 0) die(2, "fstat failed");
    len = (size_t)st.st_size;
    void* p = nullptr;
    if (len) {
        p = mmap(nullptr, len, PROT_READ, MAP_SHARED, fd, 0);
        if (p == MAP_FAILED) die(2, ("mmap failed: " + path).c_str());
    }
    ::close(fd);
    return (const uint8_t*)p;
}

int64_t to_i64(std::string_view v) {
    int64_t x = 0;
    auto r = std::from_chars(v.data(), v.data() + v.size(), x);
    if (r.ec != std::errc()) die(2, "bad number in meta.txt");
    return x;
}

// Logical value of row i (switch per call: used only for sparse accesses)
inline int64_t getv(const Col& c, uint64_t i) {
    if (c.enc == E_SEQ) return c.base + (int64_t)i;
    switch (c.width) {
        case 1: return c.base + (int64_t)c.data[i];
        case 2: return c.base + (int64_t)((const uint16_t*)c.data)[i];
        case 4: return c.base + (int64_t)((const uint32_t*)c.data)[i];
        default: return c.base + (int64_t)((const uint64_t*)c.data)[i];
    }
}

// Map page tables for rows [rb, re) of a column in one call (cheaper than ~64 KB fault-around per trap).
// Purely a performance hint: failure (old kernel) is ignored.
inline void populate(const Col& c, uint64_t rb, uint64_t re) {
    if (!c.data || c.enc != E_FOR || re <= rb) return;
    uintptr_t s = ((uintptr_t)(c.data + rb * (uint64_t)c.width)) & ~(uintptr_t)4095;
    uintptr_t e = ((uintptr_t)(c.data + re * (uint64_t)c.width) + 4095) & ~(uintptr_t)4095;
    uintptr_t lim = ((uintptr_t)c.data + c.len + 4095) & ~(uintptr_t)4095;
    if (e > lim) e = lim;
    if (e > s) madvise((void*)s, e - s, MADV_POPULATE_READ);
}

struct SeqP { uint64_t operator[](uint64_t i) const { return i; } };

// ---------------- perfect hash for the selected stored r_pump values ----------------
// Group g: slot(v) = ((v * M[g]) mod 2^L) >> (L-6), L = lane bits (16 or 32). tab[g][slot] holds the member
// mapped there (empty slots hold the group's first member v0, whose own slot != that slot, so they never match).
struct PH {
    int G = 0;
    uint32_t M[8];
    alignas(64) uint16_t t16[8][64];
    alignas(64) uint32_t t32[8][64];
    uint32_t kof[8][64];
};
inline unsigned hslot(uint64_t v, uint32_t M, int L) {
    return L == 16 ? (unsigned)(((uint32_t)v * M) & 0xFFFFu) >> 10 : (unsigned)((uint32_t)v * M) >> 26;
}
bool build_ph(const std::vector<uint64_t>& sel, int L, PH& ph) {
    const size_t K = sel.size();
    if (K == 0) return false;
    for (int G = (int)std::max<size_t>(1, (K + 29) / 30); G <= 8; G++) {
        bool ok = true;
        for (int g = 0; g < G && ok; g++) {
            const size_t a = K * g / G, b = K * (g + 1) / G;
            uint64_t seed = 0x9E3779B97F4A7C15ull ^ (uint64_t)(g * 7919 + G * 104729);
            bool found = false;
            uint32_t M = 1;
            for (int t = 0; t < 4096 && !found; t++) {
                seed = seed * 6364136223846793005ull + 1442695040888963407ull;
                M = (uint32_t)(seed >> 32) | 1u;
                if (L == 16) M &= 0xFFFFu;
                uint64_t occ = 0;
                bool col = false;
                for (size_t i = a; i < b; i++) {
                    unsigned h = hslot(sel[i], M, L);
                    if ((occ >> h) & 1) { col = true; break; }
                    occ |= 1ull << h;
                }
                found = !col;
            }
            if (!found) { ok = false; break; }
            ph.M[g] = M;
            for (int j = 0; j < 64; j++) { ph.t16[g][j] = (uint16_t)sel[a]; ph.t32[g][j] = (uint32_t)sel[a]; ph.kof[g][j] = (uint32_t)a; }
            for (size_t i = a; i < b; i++) {
                unsigned h = hslot(sel[i], M, L);
                ph.t16[g][h] = (uint16_t)sel[i]; ph.t32[g][h] = (uint32_t)sel[i]; ph.kof[g][h] = (uint32_t)i;
            }
        }
        if (ok) { ph.G = G; return true; }
    }
    return false;
}

struct Match { uint32_t off, k; };   // row offset within the unit, local pump index

// u16 lanes: 32 rows per vector
template <int GF>
void scan16(const uint16_t* p, uint64_t b, uint64_t e, const PH& ph, std::vector<Match>& out) {
    const int G = GF ? GF : ph.G;
    __m512i T0[8], T1[8], VM[8];
    for (int g = 0; g < G; g++) {
        T0[g] = _mm512_load_si512(ph.t16[g]); T1[g] = _mm512_load_si512(ph.t16[g] + 32);
        VM[g] = _mm512_set1_epi16((short)ph.M[g]);
    }
    auto body = [&](__m512i x, uint64_t i, __mmask32 valid) {
        for (int g = 0; g < G; g++) {
            __m512i h = _mm512_srli_epi16(_mm512_mullo_epi16(x, VM[g]), 10);
            __m512i c = _mm512_permutex2var_epi16(T0[g], h, T1[g]);
            uint32_t m = _mm512_cmpeq_epi16_mask(c, x) & valid;
            while (__builtin_expect(m != 0, 0)) {
                unsigned j = __builtin_ctz(m); m &= m - 1;
                unsigned slot = hslot(p[i + j], ph.M[g], 16);
                out.push_back(Match{(uint32_t)(i + j - b), ph.kof[g][slot]});
            }
        }
    };
    uint64_t i = b;
    for (; i + 32 <= e; i += 32) body(_mm512_loadu_si512(p + i), i, 0xFFFFFFFFu);
    if (i < e) {
        __mmask32 valid = (__mmask32)((1ull << (e - i)) - 1);
        body(_mm512_maskz_loadu_epi16(valid, p + i), i, valid);
    }
    // per-group processing order within a vector can emit rows out of order when G > 1
    if (G > 1) std::sort(out.begin(), out.end(), [](const Match& a, const Match& c) { return a.off < c.off; });
}

// u32 lanes: 16 rows per vector, 64-slot table via two vpermt2d + blend
template <int GF>
void scan32(const uint32_t* p, uint64_t b, uint64_t e, const PH& ph, std::vector<Match>& out) {
    const int G = GF ? GF : ph.G;
    __m512i T0[8], T1[8], T2[8], T3[8], VM[8];
    for (int g = 0; g < G; g++) {
        T0[g] = _mm512_load_si512(ph.t32[g]); T1[g] = _mm512_load_si512(ph.t32[g] + 16);
        T2[g] = _mm512_load_si512(ph.t32[g] + 32); T3[g] = _mm512_load_si512(ph.t32[g] + 48);
        VM[g] = _mm512_set1_epi32((int)ph.M[g]);
    }
    const __m512i b32 = _mm512_set1_epi32(32);
    auto body = [&](__m512i x, uint64_t i, __mmask16 valid) {
        for (int g = 0; g < G; g++) {
            __m512i h = _mm512_srli_epi32(_mm512_mullo_epi32(x, VM[g]), 26);
            __m512i lo = _mm512_permutex2var_epi32(T0[g], h, T1[g]);
            __m512i hi = _mm512_permutex2var_epi32(T2[g], h, T3[g]);
            __m512i c = _mm512_mask_blend_epi32(_mm512_test_epi32_mask(h, b32), lo, hi);
            uint32_t m = _mm512_cmpeq_epi32_mask(c, x) & valid;
            while (__builtin_expect(m != 0, 0)) {
                unsigned j = __builtin_ctz(m); m &= m - 1;
                unsigned slot = hslot(p[i + j], ph.M[g], 32);
                out.push_back(Match{(uint32_t)(i + j - b), ph.kof[g][slot]});
            }
        }
    };
    uint64_t i = b;
    for (; i + 16 <= e; i += 16) body(_mm512_loadu_si512(p + i), i, 0xFFFFu);
    if (i < e) {
        __mmask16 valid = (__mmask16)((1u << (e - i)) - 1);
        body(_mm512_maskz_loadu_epi32(valid, p + i), i, valid);
    }
    if (G > 1) std::sort(out.begin(), out.end(), [](const Match& a, const Match& c) { return a.off < c.off; });
}

// general membership: direct table over [smin, smax] when small, else binary search
struct GenSel {
    uint64_t smin = 0, smax = 0;
    std::vector<int32_t> tab;   // empty => binary search
    const std::vector<uint64_t>* sel = nullptr;
};
template <class P>
void scan_gen(P p, uint64_t b, uint64_t e, const GenSel& gs, std::vector<Match>& out) {
    for (uint64_t i = b; i < e; i++) {
        const uint64_t v = (uint64_t)p[i];
        if (v < gs.smin || v > gs.smax) continue;
        int64_t k;
        if (!gs.tab.empty()) {
            k = gs.tab[v - gs.smin];
            if (k < 0) continue;
        } else {
            auto it = std::lower_bound(gs.sel->begin(), gs.sel->end(), v);
            if (it == gs.sel->end() || *it != v) continue;
            k = it - gs.sel->begin();
        }
        out.push_back(Match{(uint32_t)(i - b), (uint32_t)k});
    }
}

struct Tup {   // one (partial) group: logical values
    int64_t day, cnt, flow, pmax, power;
    uint32_t k;
};

void spin_until(const std::atomic<int>& a, int target) {
    unsigned n = 0;
    while (a.load(std::memory_order_acquire) < target) {
        if (++n < 4000) _mm_pause(); else sched_yield();
    }
}

void write_all(const char* p, size_t n) {
    while (n) {
        ssize_t w = ::write(1, p, n);
        if (w < 0) { if (errno == EINTR) continue; die(1, "write failed"); }
        p += w; n -= (size_t)w;
    }
}

// ---------------- the query state ----------------
struct Q {
    Col r_pump, r_day, r_flow, r_pres, r_power;
    int64_t d_lo, d_hi;
    std::vector<uint64_t> sel;     // stored r_pump values of the selected pumps, ascending (= p_id order)
    std::vector<int64_t> pid;      // p_id per local index
    int mode = 0;                  // 1: scan16, 2: scan32, 0: general
    PH ph;
    GenSel gs;
    uint64_t lo = 0, hi = 0, U = 65536, nunits = 0, upr = 1, nreg = 1;
    std::vector<std::vector<Tup>> unit_out;
    std::atomic<uint64_t> next{0};
    std::atomic<int> p1_done{0}, go2{0};
    int nth = 1, nth2 = 1;
    std::vector<std::string> outbuf;
    std::vector<const char*> outp;
    std::vector<size_t> outn;
    std::atomic<int> p2_done{0};
    std::vector<pthread_t> th;
    std::vector<uint32_t> kbeg;    // phase-2 k ranges
};
Q q;

void run_unit(uint64_t u, std::vector<Match>& mt, std::vector<Tup>& acc, std::vector<uint32_t>& touched) {
    const uint64_t b = q.lo + u * q.U, e = std::min(q.hi, b + q.U);
    mt.clear();
    if(!getenv("NOPOP1")) populate(q.r_pump, b, e);
    if (q.mode == 1) {
        if (q.ph.G == 1) scan16<1>((const uint16_t*)q.r_pump.data, b, e, q.ph, mt);
        else scan16<0>((const uint16_t*)q.r_pump.data, b, e, q.ph, mt);
    } else if (q.mode == 2) {
        if (q.ph.G == 1) scan32<1>((const uint32_t*)q.r_pump.data, b, e, q.ph, mt);
        else scan32<0>((const uint32_t*)q.r_pump.data, b, e, q.ph, mt);
    } else {
        const Col& c = q.r_pump;
        if (c.enc == E_SEQ) scan_gen(SeqP{}, b, e, q.gs, mt);
        else switch (c.width) {
            case 1: scan_gen((const uint8_t*)c.data, b, e, q.gs, mt); break;
            case 2: scan_gen((const uint16_t*)c.data, b, e, q.gs, mt); break;
            case 4: scan_gen((const uint32_t*)c.data, b, e, q.gs, mt); break;
            default: scan_gen((const uint64_t*)c.data, b, e, q.gs, mt); break;
        }
    }
    std::vector<Tup>& out = q.unit_out[u];
    if (mt.empty()) return;
    const uint64_t fr = b + mt.front().off, lr = b + mt.back().off + 1;
    if(!getenv("NOPOP2")){populate(q.r_day, fr, lr); populate(q.r_flow, fr, lr); populate(q.r_pres, fr, lr); populate(q.r_power, fr, lr);}
    int64_t cur = INT64_MIN;
    auto flush = [&]() {
        for (uint32_t k : touched) { out.push_back(acc[k]); acc[k].cnt = 0; }
        touched.clear();
    };
    for (const Match& m : mt) {
        const uint64_t r = b + m.off;
        const int64_t day = getv(q.r_day, r);
        if (day < q.d_lo || day >= q.d_hi) continue;        // always in range on the sorted path
        if (day != cur) { flush(); cur = day; }
        Tup& a = acc[m.k];
        const int64_t fl = getv(q.r_flow, r), pr = getv(q.r_pres, r), pw = getv(q.r_power, r);
        if (a.cnt == 0) { a = Tup{day, 1, fl, pr, pw, m.k}; touched.push_back(m.k); }
        else { a.cnt++; a.flow += fl; if (pr > a.pmax) a.pmax = pr; a.power += pw; }
    }
    flush();
    // order the unit's tuples by k, keeping row (= emission) order within a k
    if (out.size() <= 64) {   // insertion sort: stable, no temporary buffer (no malloc in workers)
        for (size_t i = 1; i < out.size(); i++) {
            Tup t = out[i]; size_t j = i;
            while (j > 0 && out[j - 1].k > t.k) { out[j] = out[j - 1]; j--; }
            out[j] = t;
        }
    } else {
        std::stable_sort(out.begin(), out.end(), [](const Tup& x, const Tup& y) { return x.k < y.k; });
    }
}

// AVG(DECIMAL) as DuckDB computes it: (long double)sum / ((long double)(double)count * 100), rounded to double.
// Printed as the shortest round-trip string (std::to_chars). Fast exact case: when sum/count is a whole number of
// cents S1 with |S1| < 10^7 and x is the correctly rounded double of S1/100, the shortest string of x is the decimal
// S1/100 itself without trailing zeros (<= 15 significant digits round-trip uniquely; below 10^5 the fixed form is
// never longer than the scientific one, which is what to_chars would pick).
inline char* format_avg(int64_t sum, int64_t cnt, char* o, char* end) {
    const double x = (double)((long double)sum / ((long double)(double)cnt * 100.0L));
    if (cnt > 0 && sum % cnt == 0) {
        const int64_t s1 = sum / cnt;
        if (s1 > -10000000 && s1 < 10000000 && (double)s1 / 100.0 == x) {
            uint64_t u = s1 < 0 ? (uint64_t)(-s1) : (uint64_t)s1;
            if (s1 < 0) *o++ = '-';
            o = format_int((int64_t)(u / 100), o);
            const unsigned f = (unsigned)(u % 100);
            if (f) { *o++ = '.'; *o++ = char('0' + f / 10); if (f % 10) *o++ = char('0' + f % 10); }
            return o;
        }
    }
    return std::to_chars(o, end, x).ptr;
}

// Per-thread memory window (own 2 MB page-table pages, mapped before any thread starts): stack + bump area.
constexpr size_t WIN = size_t(4) << 20, STK = size_t(1) << 18, MAXLINE = 160;
uint8_t* windows = nullptr;

void phase2(int w) {
    const uint32_t k0 = q.kbeg[w], k1 = q.kbeg[w + 1];
    if (k0 >= k1) return;
    const uint32_t nk = k1 - k0;
    size_t count = 0;
    // counted first so that everything fits in the thread's window (no allocation)
    for (auto& v : q.unit_out) {
        auto a = std::lower_bound(v.begin(), v.end(), k0, [](const Tup& t, uint32_t k) { return t.k < k; });
        auto b = std::lower_bound(a, v.end(), k1, [](const Tup& t, uint32_t k) { return t.k < k; });
        count += (size_t)(b - a);
    }
    const size_t bytes = (nk + 1) * sizeof(uint32_t) + 64 + count * sizeof(Tup) + 64 + count * MAXLINE;
    std::vector<uint8_t> heap;
    uint8_t* base;
    if (bytes <= WIN - STK) base = windows + WIN * (size_t)w + STK;
    else { heap.resize(bytes); base = heap.data(); }
    uint32_t* cnt = (uint32_t*)base;
    Tup* srt = (Tup*)(((uintptr_t)(cnt + nk + 1) + 63) & ~(uintptr_t)63);
    char* obeg = (char*)(srt + count);
    memset(cnt, 0, (nk + 1) * sizeof(uint32_t));
    for (auto& v : q.unit_out) {
        auto a = std::lower_bound(v.begin(), v.end(), k0, [](const Tup& t, uint32_t k) { return t.k < k; });
        for (; a != v.end() && a->k < k1; ++a) cnt[a->k - k0 + 1]++;
    }
    for (uint32_t i = 0; i < nk; i++) cnt[i + 1] += cnt[i];
    // stable scatter by k (keeps unit order, i.e. day order on the sorted path); cnt[k] becomes the end of bucket k
    for (auto& v : q.unit_out) {
        auto a = std::lower_bound(v.begin(), v.end(), k0, [](const Tup& t, uint32_t k) { return t.k < k; });
        for (; a != v.end() && a->k < k1; ++a) srt[cnt[a->k - k0]++] = *a;
    }
    char* o = obeg;
    const char* oend = obeg + count * MAXLINE;
    for (uint32_t kk = 0; kk < nk; kk++) {
        Tup* a = srt + (kk ? cnt[kk - 1] : 0);
        Tup* z = srt + cnt[kk];
        if (a == z) continue;
        bool sorted = true;
        for (Tup* t = a + 1; t < z; t++) if (t->day < t[-1].day) { sorted = false; break; }
        if (!sorted) std::stable_sort(a, z, [](const Tup& x, const Tup& y) { return x.day < y.day; });
        const int64_t pid = q.pid[k0 + kk];
        char pbuf[24];
        char* pe = format_int(pid, pbuf);
        const size_t plen = (size_t)(pe - pbuf);
        for (Tup* t = a; t < z;) {
            Tup g = *t++;
            while (t < z && t->day == g.day) {
                g.cnt += t->cnt; g.flow += t->flow; g.power += t->power; if (t->pmax > g.pmax) g.pmax = t->pmax;
                ++t;
            }
            memcpy(o, pbuf, plen); o += plen; *o++ = '|';
            o = format_date(g.day, o); *o++ = '|';
            o = format_int(g.cnt, o); *o++ = '|';
            o = format_avg(g.flow, g.cnt, o, (char*)oend); *o++ = '|';
            o = format_decimal(g.pmax, o); *o++ = '|';
            o = format_int(g.power, o); *o++ = '\n';
        }
    }
    if (!heap.empty()) { q.outbuf[w].assign(obeg, (size_t)(o - obeg)); q.outp[w] = q.outbuf[w].data(); }
    else q.outp[w] = obeg;
    q.outn[w] = (size_t)(o - obeg);
}

// Work item i -> unit: consecutive items go to different 2 MB regions of the column files, so that concurrent
// threads populate different page-table pages (one lock per 2 MB) instead of queueing on the same one.
void phase1(std::vector<Match>& mt, std::vector<Tup>& acc, std::vector<uint32_t>& touched) {
    uint64_t i;
    const uint64_t total = q.nreg * q.upr;
    while ((i = q.next.fetch_add(1, std::memory_order_relaxed)) < total) {
        const uint64_t u = (i % q.nreg) * q.upr + i / q.nreg;
        if (u < q.nunits) run_unit(u, mt, acc, touched);
    }
}

struct Scratch {
    std::vector<Match> mt;
    std::vector<Tup> acc;
    std::vector<uint32_t> touched;
};
std::vector<Scratch> scratch;

void* worker(void* arg);
// binary spawn tree: thread t starts 2t+1 and 2t+2 (start-up latency ~log2(nth) thread creations, not nth)
void spawn_children(int tid) {
    pthread_attr_t attr;
    pthread_attr_init(&attr);
    for (int c = 2 * tid + 1; c <= 2 * tid + 2 && c < q.nth; c++) {
        pthread_attr_setstack(&attr, windows + WIN * (size_t)c, STK);
        if (pthread_create(&q.th[c], &attr, worker, (void*)(intptr_t)c) != 0) die(1, "pthread_create failed");
    }
}
void* worker(void* arg) {
    const int tid = (int)(intptr_t)arg;
    spawn_children(tid);
    phase1(scratch[tid].mt, scratch[tid].acc, scratch[tid].touched);
    q.p1_done.fetch_add(1, std::memory_order_acq_rel);
    spin_until(q.go2, 1);
    if (tid < q.nth2) phase2(tid);
    q.p2_done.fetch_add(1, std::memory_order_acq_rel);
    return nullptr;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 6) die(2, "usage: query <store_dir> <num_threads> <site> <day_from> <day_to>");
    const std::string dir = argv[1];
    const int T = std::max(1, atoi(argv[2]));
    errno = 0;
    char* endp = nullptr;
    const long long site_ll = strtoll(argv[3], &endp, 10);
    if (errno != 0 || endp == argv[3] || *endp != 0) die(2, "bad site parameter");
    if (!parse_date(argv[4], q.d_lo) || !parse_date(argv[5], q.d_hi)) die(2, "bad date parameter");
    const int64_t site = (int64_t)site_ll;
    // one malloc arena on a pre-grown heap: no mmap/brk from worker threads (see the thread start below)
    mallopt(M_ARENA_MAX, 1);
    mallopt(M_MMAP_THRESHOLD, 32 << 20);
    mallopt(M_TRIM_THRESHOLD, 1 << 30);
    mallopt(M_TOP_PAD, 64 << 20);

    // ---- meta.txt: only the tables/columns we need ----
    std::string meta;
    {
        int fd = ::open((dir + "/meta.txt").c_str(), O_RDONLY | O_CLOEXEC);
        if (fd < 0) die(2, "cannot open meta.txt");
        char buf[65536];
        ssize_t n;
        while ((n = ::read(fd, buf, sizeof buf)) > 0) meta.append(buf, (size_t)n);
        ::close(fd);
    }
    Tab P, R;
    Col p_id, p_site;
    Col* cur_cols[16] = {};
    const char* cur_names[16] = {};
    int ncur = 0;
    Tab* curT = nullptr;
    {
        size_t pos = 0;
        while (pos < meta.size()) {
            size_t eol = meta.find('\n', pos);
            if (eol == std::string::npos) eol = meta.size();
            std::string_view line(meta.data() + pos, eol - pos);
            pos = eol + 1;
            std::vector<std::string_view> tok;
            for (size_t i = 0; i < line.size();) {
                while (i < line.size() && (line[i] == ' ' || line[i] == '\t' || line[i] == '\r')) i++;
                size_t j = i;
                while (j < line.size() && line[j] != ' ' && line[j] != '\t' && line[j] != '\r') j++;
                if (j > i) tok.push_back(line.substr(i, j - i));
                i = j;
            }
            if (tok.empty()) continue;
            auto val = [&](std::string_view key, std::string_view& out) {
                for (size_t i = 1; i < tok.size(); i++)
                    if (tok[i].size() > key.size() && tok[i].substr(0, key.size()) == key && tok[i][key.size()] == '=') {
                        out = tok[i].substr(key.size() + 1); return true;
                    }
                return false;
            };
            std::string_view v;
            if (tok[0] == "table") {
                curT = nullptr; ncur = 0;
                if (!val("name", v)) continue;
                if (v == "pump") { curT = &P; cur_cols[0] = &p_id; cur_names[0] = "p_id"; cur_cols[1] = &p_site; cur_names[1] = "p_site"; ncur = 2; }
                else if (v == "reading") {
                    curT = &R;
                    cur_cols[0] = &q.r_pump; cur_names[0] = "r_pump"; cur_cols[1] = &q.r_day; cur_names[1] = "r_day";
                    cur_cols[2] = &q.r_flow; cur_names[2] = "r_flow"; cur_cols[3] = &q.r_pres; cur_names[3] = "r_pressure";
                    cur_cols[4] = &q.r_power; cur_names[4] = "r_power"; ncur = 5;
                }
                if (!curT) continue;
                curT->found = true;
                if (val("rows", v)) curT->rows = (uint64_t)to_i64(v);
                if (val("block_rows", v)) curT->block_rows = (uint64_t)to_i64(v);
                if (val("nblocks", v)) curT->nblocks = (uint64_t)to_i64(v);
            } else if (tok[0] == "col" && curT) {
                if (!val("name", v)) continue;
                for (int c = 0; c < ncur; c++) {
                    if (v != cur_names[c]) continue;
                    Col& C = *cur_cols[c];
                    C.found = true;
                    std::string_view x;
                    if (val("kind", x)) C.kind = std::string(x);
                    if (val("enc", x)) C.enc = x == "seq" ? E_SEQ : x == "for" ? E_FOR : E_OTHER;
                    if (val("width", x)) C.width = (int)to_i64(x);
                    if (val("base", x)) C.base = to_i64(x);
                    if (val("min", x)) C.min = to_i64(x);
                    if (val("max", x)) C.max = to_i64(x);
                    if (val("sorted", x)) C.sorted = to_i64(x) != 0;
                }
            }
        }
    }
    if (!P.found || !R.found) die(2, "meta.txt: table pump/reading missing");
    for (Col* c : {&p_id, &p_site, &q.r_pump, &q.r_day, &q.r_flow, &q.r_pres, &q.r_power}) {
        if (!c->found) die(2, "meta.txt: column missing");
        if (c->enc == E_OTHER || (c->enc == E_FOR && c->width != 1 && c->width != 2 && c->width != 4 && c->width != 8))
            die(2, "meta.txt: unexpected encoding of a numeric column");
    }
    auto map_col = [&](Col& c, const char* table, const char* name, uint64_t rows) {
        if (c.enc != E_FOR || rows == 0) return;
        c.data = map_file(dir + "/" + table + "/" + name + ".data", c.len);
        if (c.len < rows * (uint64_t)c.width) die(2, "column file shorter than rows*width");
    };

    // ---- fact: r_day sorted (guaranteed by the sort key, checked per store) ----
    const bool day_sorted = q.r_day.sorted;
    fprintf(stderr, "PATH r_day_sorted=%s\n", day_sorted ? "fast" : "general");

    const bool any = q.d_lo < q.d_hi && P.rows > 0 && R.rows > 0 && site >= p_site.min && site <= p_site.max;
    if (any) {
        // ---- pumps of the site ----
        map_col(p_site, "pump", "p_site", P.rows);
        map_col(p_id, "pump", "p_id", P.rows);
        populate(p_site, 0, P.rows);
        std::vector<uint64_t> prow;
        const uint64_t target = (uint64_t)(site - p_site.base);
        if (p_site.enc == E_SEQ) {
            if (target < P.rows) prow.push_back(target);
        } else if (p_site.width == 2 || p_site.width == 4) {
            const uint64_t n = P.rows;
            if (p_site.width == 2) {
                const uint16_t* ps = (const uint16_t*)p_site.data;
                const __m512i t = _mm512_set1_epi16((short)(uint16_t)target);
                uint64_t i = 0;
                for (; i + 32 <= n; i += 32) {
                    uint32_t m = _mm512_cmpeq_epi16_mask(_mm512_loadu_si512(ps + i), t);
                    while (m) { prow.push_back(i + __builtin_ctz(m)); m &= m - 1; }
                }
                for (; i < n; i++) if (ps[i] == (uint16_t)target) prow.push_back(i);
            } else {
                const uint32_t* ps = (const uint32_t*)p_site.data;
                const __m512i t = _mm512_set1_epi32((int)(uint32_t)target);
                uint64_t i = 0;
                for (; i + 16 <= n; i += 16) {
                    uint32_t m = _mm512_cmpeq_epi32_mask(_mm512_loadu_si512(ps + i), t);
                    while (m) { prow.push_back(i + __builtin_ctz(m)); m &= m - 1; }
                }
                for (; i < n; i++) if (ps[i] == (uint32_t)target) prow.push_back(i);
            }
        } else {
            for (uint64_t i = 0; i < P.rows; i++) if ((uint64_t)(getv(p_site, i) - p_site.base) == target) prow.push_back(i);
        }
        std::vector<int64_t> pids;
        pids.reserve(prow.size());
        for (uint64_t r : prow) pids.push_back(getv(p_id, r));
        std::sort(pids.begin(), pids.end());
        pids.erase(std::unique(pids.begin(), pids.end()), pids.end());   // PK: no-op by contract
        for (int64_t v : pids)
            if (v >= q.r_pump.min && v <= q.r_pump.max) { q.sel.push_back((uint64_t)(v - q.r_pump.base)); q.pid.push_back(v); }
    }

    if (any && !q.sel.empty()) {
        map_col(q.r_pump, "reading", "r_pump", R.rows);
        map_col(q.r_day, "reading", "r_day", R.rows);
        map_col(q.r_flow, "reading", "r_flow", R.rows);
        map_col(q.r_pres, "reading", "r_pressure", R.rows);
        map_col(q.r_power, "reading", "r_power", R.rows);
        // ---- row range ----
        if (day_sorted) {
            // first row with r_day >= v: zone map picks the block, binary search inside it; result verified
            Col& d = q.r_day;
            size_t zl = 0;
            const int64_t* zm = nullptr;
            if (R.nblocks > 0 && R.block_rows > 0) {
                zm = (const int64_t*)map_file(dir + "/reading/r_day.zmap", zl);
                if (zl < 16 * R.nblocks || (R.rows + R.block_rows - 1) / R.block_rows != R.nblocks) zm = nullptr;
            }
            auto lb = [&](int64_t v) -> uint64_t {
                if (v <= d.min) return 0;
                if (v > d.max) return R.rows;
                uint64_t rb = 0, re = R.rows;
                if (zm) {
                    uint64_t a = 0, z = R.nblocks;
                    while (a < z) { uint64_t m = (a + z) / 2; if (zm[2 * m + 1] < v) a = m + 1; else z = m; }
                    if (a < R.nblocks) { rb = a * R.block_rows; re = std::min(R.rows, rb + R.block_rows); }
                    populate(d, rb, re);
                }
                uint64_t a = rb, z = re;
                while (a < z) { uint64_t m = (a + z) / 2; if (getv(d, m) < v) a = m + 1; else z = m; }
                const bool ok = (a == 0 || getv(d, a - 1) < v) && (a == R.rows || getv(d, a) >= v);
                if (ok) return a;
                a = 0; z = R.rows;   // zone map inconsistent: plain binary search over the column
                while (a < z) { uint64_t m = (a + z) / 2; if (getv(d, m) < v) a = m + 1; else z = m; }
                return a;
            };
            q.lo = lb(q.d_lo);
            q.hi = lb(q.d_hi);
        } else {
            q.lo = 0; q.hi = R.rows;
        }
    }

    if (any && !q.sel.empty() && q.lo < q.hi) {
        // ---- membership kernel ----
        const Col& rp = q.r_pump;
        if (rp.enc == E_FOR && rp.width == 2 && build_ph(q.sel, 16, q.ph)) q.mode = 1;
        else if (rp.enc == E_FOR && rp.width == 4 && build_ph(q.sel, 32, q.ph)) q.mode = 2;
        else {
            q.mode = 0;
            q.gs.smin = q.sel.front(); q.gs.smax = q.sel.back(); q.gs.sel = &q.sel;
            if (q.gs.smax - q.gs.smin < (1u << 22)) {
                q.gs.tab.assign(q.gs.smax - q.gs.smin + 1, -1);
                for (size_t k = 0; k < q.sel.size(); k++) q.gs.tab[q.sel[k] - q.gs.smin] = (int32_t)k;
            }
        }
        fprintf(stderr, "PATH r_pump_simd_phash=%s\n", q.mode ? "fast" : "general");

        tA=nowus();
        // ---- work split ----
        const uint64_t n = q.hi - q.lo;
        const uint64_t ROWS_PER_THREAD = 98304;
        q.nth = (int)std::min<uint64_t>((uint64_t)std::min(T, 256), std::max<uint64_t>(1, n / ROWS_PER_THREAD));
        q.U = 65536;
        while (q.U > 8192 && (n + q.U - 1) / q.U < (uint64_t)q.nth * 3) q.U /= 2;
        q.nunits = (n + q.U - 1) / q.U;
        {
            const uint64_t region_rows = (uint64_t(2) << 20) / (uint64_t)std::max(1, q.r_pump.width);
            q.upr = std::max<uint64_t>(1, region_rows / q.U);
            q.nreg = (q.nunits + q.upr - 1) / q.upr;
        }
        q.unit_out.resize(q.nunits);
        // Everything a worker needs is allocated here, before any thread starts: an mmap/brk (thread stack,
        // new malloc arena) needs mmap_lock for writing and stalls behind the workers' MADV_POPULATE_READ.
        scratch.resize(q.nth);
        for (auto& sc : scratch) {
            sc.mt.reserve(std::min<uint64_t>(q.U, 4096));
            sc.acc.assign(q.sel.size(), Tup{0, 0, 0, 0, 0, 0});
            sc.touched.reserve(q.sel.size());
        }
        for (auto& v : q.unit_out) v.reserve(std::min<uint64_t>(256, q.sel.size() * 2));
        {   // one 4 MB window per thread, 2 MB aligned (virtual only; pages are touched lazily)
            uint8_t* m = (uint8_t*)mmap(nullptr, WIN * (size_t)(q.nth + 1), PROT_READ | PROT_WRITE,
                                        MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
            if (m == MAP_FAILED) die(1, "mmap of thread windows failed");
            windows = (uint8_t*)(((uintptr_t)m + (WIN / 2 - 1)) & ~(uintptr_t)(WIN / 2 - 1));
        }
        q.th.resize(q.nth);
        q.outp.assign(q.nth, nullptr);
        q.outn.assign(q.nth, 0);
        q.outbuf.resize(q.nth);
        spawn_children(0);
        phase1(scratch[0].mt, scratch[0].acc, scratch[0].touched);
        tB=nowus();
        spin_until(q.p1_done, q.nth - 1);
        tC=nowus();
        // ---- phase 2 plan: split pumps over threads when the result is large ----
        size_t tot = 0;
        for (auto& v : q.unit_out) tot += v.size();
        const uint32_t K = (uint32_t)q.sel.size();
        q.nth2 = (int)std::min<uint64_t>({(uint64_t)q.nth, (uint64_t)K, std::max<uint64_t>(1, tot / 256)});
        q.kbeg.resize(q.nth2 + 1);
        for (int w = 0; w <= q.nth2; w++) q.kbeg[w] = (uint32_t)((uint64_t)K * w / q.nth2);
        q.go2.store(1, std::memory_order_release);
        phase2(0);
        spin_until(q.p2_done, q.nth - 1);   // no join: _exit below ends the (finished) threads
        tD=nowus();
        for (int w = 0; w < q.nth2; w++) if (q.outn[w]) write_all(q.outp[w], q.outn[w]);
    }
    if(q.nth2) fprintf(stderr,"prep %.0f main_p1 %.0f wait_p1 %.0f p2 %.0f end %.0f | nth %d nunits %lu nth2 %d\n",tA-T0,tB-tA,tC-tB,tD-tC,nowus()-T0,q.nth,q.nunits,q.nth2);
    fflush(stderr);
    _exit(0);
}
