// q18.cpp -- AgentDB P1, template q18 (TPC-H Q18 "large volume customers", parameter $1 = quantity threshold).
//
//   SELECT c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice, sum(l_quantity)
//   FROM customer, orders, lineitem
//   WHERE o_orderkey IN (SELECT l_orderkey FROM lineitem GROUP BY l_orderkey HAVING sum(l_quantity) > $1)
//     AND c_custkey = o_custkey AND o_orderkey = l_orderkey
//   GROUP BY c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice
//   ORDER BY o_totalprice DESC, o_orderdate, o_orderkey LIMIT 100;
//
// Usage: ./q18 <store_dir> <num_threads> <threshold>
//
// o_orderkey is the primary key of orders and c_custkey the primary key of customer, so every group is exactly
// one orders row that has at least one lineitem; its sum(l_quantity) is the sum over the order's lineitems and
// it must be > $1.  The answer is the top 100 of those orders by (o_totalprice DESC, o_orderdate, o_orderkey).
//
// Fast path (facts read from the store, see REPORT.md): orders.li_offsets CSR gives each order's contiguous
// lineitem range, so sum(l_quantity) of an order is a sum over a short contiguous range -- no hashing.
//   count pruning : an order with k lineitems has sum <= k*max(l_quantity) -> only k in [klo,khi] can qualify.
//   A sample of the first orders estimates how many orders qualify and picks one of two plans:
//   route P (many qualify)  : pass over o_totalprice only -> the 256 most expensive orders; evaluate them in
//                             output order with a few pread()s until 100 qualify.  If fewer than 100 of them
//                             qualify, fall through to route G.
//   route G (few qualify / fallback): pass over li_offsets, sums for the orders in the count range; once a
//                             thread holds 100 qualifying orders it switches to "o_totalprice >= my 100th best
//                             price" as the first test (the bound is shared between threads).
// General path (any of the facts missing): sums per order through l_orderkey_row or a hash table on l_orderkey.
#include "q18store.h"
#include "../../pathlog.h"   // [pathlog] instrumentation: PATH lines on stderr

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <climits>
#include <unordered_map>

#include <immintrin.h>
#include <pthread.h>
#include <sched.h>
#include <time.h>

using i128 = __int128;
static const int LIMIT = 100;   // LIMIT 100 of the template

#ifdef TIMING
static double now_ms() { timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec * 1e3 + t.tv_nsec * 1e-6; }
#define TMARK(name) do { double t_ = now_ms(); std::fprintf(stderr, "  %-12s %8.3f ms\n", name, t_ - g_t); g_t = t_; } while (0)
static double g_t;
#else
#define TMARK(name) do { } while (0)
#endif

[[noreturn]] static void violated(const char* what) {
    std::fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    std::fflush(stderr);
    _exit(3);
}

// ------------------------------------------------------------------------------------------------------------
// Parameter: CAST($1 AS DECIMAL(15,2)) from the command-line spelling -> exact hundredths.
// Accepts [ws][+-]digits[.digits][e[+-]digits][ws]; digits beyond the 2nd fractional one round half away from
// zero (DuckDB's string -> DECIMAL cast). Returns false when the value is not a valid DECIMAL(15,2).
// ------------------------------------------------------------------------------------------------------------
static bool parse_dec2(const char* s, int64_t& out) {
    while (*s == ' ' || *s == '\t' || *s == '\n' || *s == '\r' || *s == '\f' || *s == '\v') s++;
    bool neg = false;
    if (*s == '+' || *s == '-') { neg = (*s == '-'); s++; }
    char dig[80]; int nd = 0; long point = 0; bool any = false;
    while (*s >= '0' && *s <= '9') { if (nd >= 64) return false; dig[nd++] = *s++; any = true; }
    point = nd;
    if (*s == '.') {
        s++;
        while (*s >= '0' && *s <= '9') { if (nd >= 64) return false; dig[nd++] = *s++; any = true; }
    }
    if (!any) return false;
    long ex = 0;
    if (*s == 'e' || *s == 'E') {
        s++;
        bool eneg = false;
        if (*s == '+' || *s == '-') { eneg = (*s == '-'); s++; }
        if (!(*s >= '0' && *s <= '9')) return false;
        while (*s >= '0' && *s <= '9') { ex = ex * 10 + (*s++ - '0'); if (ex > 1000) return false; }
        if (eneg) ex = -ex;
    }
    while (*s == ' ' || *s == '\t' || *s == '\n' || *s == '\r' || *s == '\f' || *s == '\v') s++;
    if (*s) return false;
    long p = point + ex + 2;                 // the first p digits form the integer number of hundredths
    i128 v = 0;
    const i128 lim = (i128)1000000000000000LL;   // 10^15: DECIMAL(15,2) holds |v| < 10^15 hundredths
    for (long i = 0; i < p; i++) {
        int d = (i < nd) ? dig[i] - '0' : 0;
        v = v * 10 + d;
        if (v >= lim * 10) return false;
    }
    if (p >= 0 && p < nd && dig[p] >= '5') v += 1;   // round half away from zero on the first dropped digit
    if (v >= lim) return false;
    out = neg ? -(int64_t)v : (int64_t)v;
    return true;
}

// ------------------------------------------------------------------------------------------------------------
// Top-100 by (o_totalprice DESC, o_orderdate ASC, o_orderkey ASC)
// ------------------------------------------------------------------------------------------------------------
struct Ent {
    i128 sum;        // sum(l_quantity) in hundredths
    int64_t price;   // o_totalprice in hundredths
    int64_t tb1;     // tie-break 1: o_orderdate   (0   when orders rows are stored in (o_orderdate,o_orderkey) order)
    int64_t tb2;     // tie-break 2: o_orderkey    (row when orders rows are stored in (o_orderdate,o_orderkey) order)
    int64_t row;     // orders row
};
static inline bool better(const Ent& a, const Ent& b) {
    if (a.price != b.price) return a.price > b.price;
    if (a.tb1 != b.tb1) return a.tb1 < b.tb1;
    return a.tb2 < b.tb2;
}
struct alignas(64) TopK {
    int64_t cut = INT64_MIN;     // once full: price of the worst kept entry; an order must have price >= cut
    int n = 0;
    Ent h[LIMIT];                // heap with the worst kept entry at h[0]
    TopK() {}                    // user-provided: h[] is not zero-filled
    inline void offer(const Ent& e) {
        if (n < LIMIT) {
            h[n++] = e; std::push_heap(h, h + n, better);
            if (n == LIMIT) cut = h[0].price;
        } else if (better(e, h[0])) {
            std::pop_heap(h, h + n, better); h[n - 1] = e; std::push_heap(h, h + n, better);
            cut = h[0].price;
        }
    }
};

// ------------------------------------------------------------------------------------------------------------
// Output
// ------------------------------------------------------------------------------------------------------------
static char* put_u128(char* o, unsigned __int128 v) {
    char t[48]; int n = 0;
    do { t[n++] = char('0' + (int)(v % 10)); v /= 10; } while (v);
    while (n) *o++ = t[--n];
    return o;
}
static char* put_u64(char* o, uint64_t v) {
    char t[24]; int n = 0;
    do { t[n++] = char('0' + (int)(v % 10)); v /= 10; } while (v);
    while (n) *o++ = t[--n];
    return o;
}
static char* put_i64(char* o, int64_t v) {
    if (v < 0) { *o++ = '-'; return put_u64(o, (uint64_t)0 - (uint64_t)v); }
    return put_u64(o, (uint64_t)v);
}
static char* put_dec2(char* o, i128 v) {   // hundredths -> "[-]int.ff"
    unsigned __int128 u = v < 0 ? (unsigned __int128)(-v) : (unsigned __int128)v;
    if (v < 0) *o++ = '-';
    if ((u >> 64) == 0) o = put_u64(o, (uint64_t)u / 100); else o = put_u128(o, u / 100);
    unsigned f = (unsigned)(u % 100);
    *o++ = '.'; *o++ = char('0' + f / 10); *o++ = char('0' + f % 10);
    return o;
}
static char* put_date(char* o, int32_t days) {
    adb::Ymd c = adb::civil_from_days(days);
    if (c.y >= 0 && c.y <= 9999) { adb::format_date(days, o); return o + 10; }
    o = put_i64(o, c.y); *o++ = '-'; *o++ = char('0' + c.m / 10); *o++ = char('0' + c.m % 10);
    *o++ = '-'; *o++ = char('0' + c.d / 10); *o++ = char('0' + c.d % 10);
    return o;
}
static void write_all(int fd, const char* p, size_t n) {
    while (n) {
        ssize_t w = ::write(fd, p, n);
        if (w < 0) { if (errno == EINTR) continue; _exit(4); }
        p += w; n -= (size_t)w;
    }
}

// ------------------------------------------------------------------------------------------------------------
// Threads: a small persistent pool.  ensure() returns after ONE pthread_create (thread 1 creates 2 and 3, thread
// t creates 2t and 2t+1), so 32 workers are up after ~5 creations in sequence.  Jobs are published through a
// generation counter; idle workers spin for a while (jobs follow each other closely) and then sleep on a
// condition variable.  Every job hands out its work through atomic counters,
// so a worker that starts late (or was never created) only means fewer hands.  The process ends with _exit().
// ------------------------------------------------------------------------------------------------------------
struct Pool {
    int nt = 1;                                  // workers including the main thread (tid 0)
    std::atomic<uint32_t> gen{0};                // job generation
    std::atomic<int> done{0};                    // workers that finished the current job
    std::atomic<int> missing{0};                 // workers that could not be created
    void (*fn)(void*, int) = nullptr;
    void* ctx = nullptr;
    pthread_mutex_t mu = PTHREAD_MUTEX_INITIALIZER;
    pthread_cond_t cv = PTHREAD_COND_INITIALIZER;
    pthread_attr_t attr;
    struct Arg { Pool* p; int tid; uint32_t seen0; bool tree; };
    std::vector<Arg> args;
    int tree_nt = 1;                             // size of the initial spawn tree

    int subtree(int c) const {                   // ids < tree_nt in the implicit binary tree below (and including) c
        int cnt = 0;
        for (int64_t lo = c, hi = c; lo < tree_nt; lo = 2 * lo, hi = 2 * hi + 1) cnt += (int)(std::min<int64_t>(hi, tree_nt - 1) - lo + 1);
        return cnt;
    }
    void spawn(int c) {
        if (c >= tree_nt) return;
        pthread_t th;
        if (pthread_create(&th, &attr, tmain, &args[(size_t)c]) != 0) missing.fetch_add(subtree(c), std::memory_order_release);
    }
    static void* tmain(void* a) { Arg* x = (Arg*)a; x->p->worker(x->tid, x->seen0, x->tree); return nullptr; }
    void worker(int tid, uint32_t seen, bool tree) {
        if (tree) { spawn(2 * tid); spawn(2 * tid + 1); }
        for (;;) {
            int spins = 0;
            while (gen.load(std::memory_order_acquire) == seen) {
                if (++spins < 50000) { _mm_pause(); continue; }
                pthread_mutex_lock(&mu);
                while (gen.load(std::memory_order_acquire) == seen) pthread_cond_wait(&cv, &mu);
                pthread_mutex_unlock(&mu);
            }
            seen++;                              // the main thread waits for everybody between two jobs
            fn(ctx, tid);
            done.fetch_add(1, std::memory_order_release);
        }
    }
    // Make the pool at least `want` workers strong (main thread only, between jobs).  The first call builds the
    // spawn tree; a later, larger request (route P fell back to route G) adds the extra workers one by one.
    void ensure(int want, int max_threads) {
        want = std::min(want, max_threads);
        if (want <= nt) return;
        if (args.empty()) {
            pthread_attr_init(&attr);
            pthread_attr_setstacksize(&attr, 256 * 1024);
            pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
            args.resize((size_t)max_threads);            // never reallocated: workers keep pointers into it
            for (int i = 0; i < max_threads; i++) args[(size_t)i] = Arg{this, i, 0, true};
            tree_nt = nt = want;
            spawn(1);
        } else {
            const uint32_t g = gen.load(std::memory_order_relaxed);
            for (int c = nt; c < want; c++) {
                args[(size_t)c].seen0 = g; args[(size_t)c].tree = false;
                pthread_t th;
                if (pthread_create(&th, &attr, tmain, &args[(size_t)c]) != 0) missing.fetch_add(1, std::memory_order_release);
            }
            nt = want;
        }
    }
    void run(void (*f)(void*, int), void* c) {
        if (nt == 1) { f(c, 0); return; }
        fn = f; ctx = c;
        done.store(0, std::memory_order_relaxed);
        gen.fetch_add(1, std::memory_order_release);
        pthread_mutex_lock(&mu); pthread_cond_broadcast(&cv); pthread_mutex_unlock(&mu);
        f(c, 0);
        for (int spins = 0; done.load(std::memory_order_acquire) + missing.load(std::memory_order_acquire) < nt - 1;)
            if (++spins < 100000) _mm_pause(); else sched_yield();
    }
};

// ------------------------------------------------------------------------------------------------------------
// Fast path
// ------------------------------------------------------------------------------------------------------------
struct Fast {
    const adb::Column *c_off, *c_price, *c_qty, *c_okey, *c_odate;
    const int32_t* off;          // orders.li_offsets (mapped)
    const void* price;           // o_totalprice values (mapped)
    const void* qty;             // l_quantity values (mapped)
    int pw, qw;                  // widths
    int64_t nrows;               // orders rows
    int64_t T;                   // threshold in hundredths
    int32_t klo, khi;            // only orders with klo <= #lineitems <= khi can qualify
    bool row_order;              // orders rows are stored in (o_orderdate, o_orderkey) order (fact) -> ties by row
    int64_t morsel;
    std::atomic<int64_t> next{0};
    std::atomic<int64_t> gcut{INT64_MIN};   // shared lower bound of the global 100th best price
    void* per_thread = nullptr;
    void (*worker)(Fast&, int) = nullptr;
};

// Sum of q[s..e): the lineitems of one order (a handful of rows).
template <class TQ> static inline int64_t sum_range(const TQ* q, int64_t s, int64_t e) {
#if defined(__AVX512BW__) && defined(__AVX512VL__) && defined(__BMI2__)
    if (sizeof(TQ) == 2 && e - s <= 16) {
        // one masked 16-lane load (masked-out lanes are never read, so no access beyond q[e-1]) + widening add
        const __m256i v = _mm256_maskz_loadu_epi16((__mmask16)_bzhi_u32(0xFFFFu, (unsigned)(e - s)), (const int16_t*)q + s);
        const __m256i d = _mm256_madd_epi16(v, _mm256_set1_epi16(1));
        __m128i x = _mm_add_epi32(_mm256_castsi256_si128(d), _mm256_extracti128_si256(d, 1));
        x = _mm_add_epi32(x, _mm_shuffle_epi32(x, 0x4E));
        x = _mm_add_epi32(x, _mm_shuffle_epi32(x, 0xB1));
        return (int64_t)_mm_cvtsi128_si32(x);
    }
#endif
    int64_t sum = 0;
    for (int64_t j = s; j < e; j++) sum += (int64_t)q[j];
    return sum;
}

// ---- sample: estimate how many orders qualify from a prefix of orders (decides the plan only, never the
// result).  Stops early once the estimate is clearly above the gate. ----
template <class TP> static inline int prefilter(const int32_t* off, const TP* price, int64_t c0, int64_t c1, int64_t cut,
                                                int32_t klo, int32_t khi, uint32_t* cand);
template <class TQ>
static void sample_orders(const Fast& f, int64_t smax, int64_t gate, int64_t& sampled, int64_t& hits) {
    const int32_t* off = f.off; const TQ* q = (const TQ*)f.qty;
    const int STEP = 1024;
    alignas(64) uint32_t cand[STEP + 16];
    sampled = 0; hits = 0;
    for (int64_t c0 = 0; c0 < smax; c0 += STEP) {
        const int64_t c1 = std::min(smax, c0 + STEP);
        if ((int64_t)off[c1] - (int64_t)off[c0] > 64 * (int64_t)STEP) break;      // huge orders: stop sampling
        int nc = prefilter<int32_t>(off, (const int32_t*)nullptr, c0, c1, INT64_MIN, f.klo, f.khi, cand);
        for (int i = 0; i < nc; i++) {
            int64_t r = cand[i];
            hits += sum_range<TQ>(q, off[r], off[r + 1]) > f.T;
        }
        sampled = c1;
        if (hits >= 64 && (i128)hits * f.nrows >= (i128)2 * gate * sampled) break;   // clearly many
    }
}
static void sample_dispatch(const Fast& f, int64_t smax, int64_t gate, int64_t& sampled, int64_t& hits) {
    switch (f.qw) {
        case 1: sample_orders<int8_t>(f, smax, gate, sampled, hits); break;
        case 2: sample_orders<int16_t>(f, smax, gate, sampled, hits); break;
        case 4: sample_orders<int32_t>(f, smax, gate, sampled, hits); break;
        default: sample_orders<int64_t>(f, smax, gate, sampled, hits); break;
    }
}

// ---- exact evaluation of one order with pread (no page gets mapped): qualifies? sum? ----
static bool eval_pread(const Fast& f, int64_t r, int64_t& sum) {
    int32_t o[2];
    f.c_off->pread_raw(r, 2, o);
    int64_t k = (int64_t)o[1] - (int64_t)o[0];
    if (k < f.klo || k > f.khi) return false;             // no lineitem, or cannot exceed the threshold
    alignas(8) char buf[512];
    const int64_t per = (int64_t)sizeof(buf) / f.qw;
    int64_t s = 0;
    for (int64_t pos = o[0]; pos < o[1];) {
        int64_t cnt = std::min<int64_t>(o[1] - pos, per);
        f.c_qty->pread_raw(pos, cnt, buf);
        switch (f.qw) {
            case 1: for (int64_t i = 0; i < cnt; i++) s += ((const int8_t*)buf)[i]; break;
            case 2: for (int64_t i = 0; i < cnt; i++) s += ((const int16_t*)buf)[i]; break;
            case 4: for (int64_t i = 0; i < cnt; i++) s += ((const int32_t*)buf)[i]; break;
            default: for (int64_t i = 0; i < cnt; i++) s += ((const int64_t*)buf)[i]; break;
        }
        pos += cnt;
    }
    sum = s;
    return s > f.T;
}

// ---- route P, pass 1: the PM most expensive orders by (o_totalprice DESC, row ASC), price column only ----
// Each thread appends the rows with price >= cut to a buffer; a full buffer is compacted to its best PM entries,
// which raises the thread's cut (so the buffer logic is correct for any data and any starting cut).  The pass
// starts from a seed cut taken from a prefix of the column (the smallest of 16 lane maxima), which normally lets
// ~0.1% of the rows through; if fewer than PM rows reach the seed, the pass is repeated without it.
static const int PM = 256;
static const int PCAP = 4096;
struct PR { int64_t price, row; };
static inline bool pr_better(const PR& a, const PR& b) { return a.price != b.price ? a.price > b.price : a.row < b.row; }
struct alignas(64) TopM {
    int64_t cut = INT64_MIN;
    int n = 0;
    PR h[PCAP];
    TopM() {}                    // user-provided: h[] is not zero-filled
    inline void push(int64_t price, int64_t row) {
        h[n].price = price; h[n].row = row;
        if (++n == PCAP) {                                      // keep the best PM, raise the cut to the PM-th
            std::nth_element(h, h + (PM - 1), h + n, pr_better);
            n = PM;
            if (h[PM - 1].price > cut) cut = h[PM - 1].price;
        }
    }
};

// Smallest of 16 lane maxima over rows [0, rows16) (rows16 a multiple of 16): at least 16 rows are >= result.
template <class TP>
static int64_t seed_cut(const TP* price, int64_t rows16) {
    int64_t mx[16];
    for (int i = 0; i < 16; i++) mx[i] = INT64_MIN;
    int64_t r = 0;
#ifdef __AVX512F__
    if (sizeof(TP) == 4) {
        const int32_t* p32 = (const int32_t*)price;
        __m512i m = _mm512_set1_epi32(INT32_MIN);
        for (; r + 16 <= rows16; r += 16) m = _mm512_max_epi32(m, _mm512_loadu_si512(p32 + r));
        alignas(64) int32_t t[16]; _mm512_store_si512(t, m);
        for (int i = 0; i < 16; i++) mx[i] = t[i];
    }
#endif
    for (; r < rows16; r++) { int64_t p = (int64_t)price[r]; if (p > mx[r & 15]) mx[r & 15] = p; }
    int64_t c = mx[0];
    for (int i = 1; i < 16; i++) c = std::min(c, mx[i]);
    return c;
}

template <class TP>
static void p1_worker(Fast& f, int tid) {
    TopM& tm = ((TopM*)f.per_thread)[tid];
    const TP* price = (const TP*)f.price;
    int64_t cut = tm.cut;
    for (;;) {
        int64_t r = f.next.fetch_add(f.morsel, std::memory_order_relaxed);
        if (r >= f.nrows) break;
        const int64_t r1 = std::min(f.nrows, r + f.morsel);
#ifdef __AVX512F__
        if (sizeof(TP) == 4) {
            const int32_t* p32 = (const int32_t*)price;
            // cut never exceeds a stored price, so it fits in 32 bits unless it is still "minus infinity"
            __m512i vcut = _mm512_set1_epi32(cut < (int64_t)INT32_MIN ? INT32_MIN : (int32_t)cut);
            for (; r + 64 <= r1; r += 64) {
                __mmask16 m0 = _mm512_cmp_epi32_mask(_mm512_loadu_si512(p32 + r), vcut, _MM_CMPINT_NLT);
                __mmask16 m1 = _mm512_cmp_epi32_mask(_mm512_loadu_si512(p32 + r + 16), vcut, _MM_CMPINT_NLT);
                __mmask16 m2 = _mm512_cmp_epi32_mask(_mm512_loadu_si512(p32 + r + 32), vcut, _MM_CMPINT_NLT);
                __mmask16 m3 = _mm512_cmp_epi32_mask(_mm512_loadu_si512(p32 + r + 48), vcut, _MM_CMPINT_NLT);
                uint64_t m = (uint64_t)m0 | ((uint64_t)m1 << 16) | ((uint64_t)m2 << 32) | ((uint64_t)m3 << 48);
                if (__builtin_expect(m != 0, 0)) {
                    do {
                        int i = __builtin_ctzll(m); m &= m - 1;
                        int64_t p = p32[r + i];
                        if (p >= cut) { tm.push(p, r + i); cut = tm.cut; }
                    } while (m);
                    vcut = _mm512_set1_epi32(cut < (int64_t)INT32_MIN ? INT32_MIN : (int32_t)cut);
                }
            }
        }
#endif
        for (; r < r1; r++) {
            int64_t p = (int64_t)price[r];
            if (p >= cut) { tm.push(p, r); cut = tm.cut; }
        }
    }
}

// ---- route G: order-at-a-time scan ----
static const int CHUNK = 2048;   // prefilter granularity (rows); candidates are buffered per chunk

// Rows r in [c0,c1) with klo <= off[r+1]-off[r] <= khi and price[r] >= cut  ->  cand[]; returns the count.
// price[] is not read at all while there is no bound (cut == INT64_MIN).
template <class TP>
static inline int prefilter(const int32_t* off, const TP* price, int64_t c0, int64_t c1, int64_t cut,
                            int32_t klo, int32_t khi, uint32_t* cand) {
    int nc = 0;
    int64_t r = c0;
    const bool nocut = (cut == INT64_MIN);
#ifdef __AVX512F__
    const __m512i vklo = _mm512_set1_epi32(klo), vkhi = _mm512_set1_epi32(khi);
    const __m512i iota = _mm512_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15);
    if (nocut) {                                    // no price bound yet: count range only
        for (; r + 16 <= c1; r += 16) {
            __m512i k = _mm512_sub_epi32(_mm512_loadu_si512(off + r + 1), _mm512_loadu_si512(off + r));
            __mmask16 m = _mm512_cmp_epi32_mask(k, vklo, _MM_CMPINT_NLT);
            m = _mm512_mask_cmp_epi32_mask(m, k, vkhi, _MM_CMPINT_LE);
            __m512i idx = _mm512_add_epi32(iota, _mm512_set1_epi32((int32_t)r));
            _mm512_storeu_si512(cand + nc, _mm512_maskz_compress_epi32(m, idx));
            nc += _mm_popcnt_u32(m);
        }
    } else if (sizeof(TP) == 4) {                   // price bound first: it rejects almost everything
        const int32_t* p32 = (const int32_t*)price;
        const __m512i vcut = _mm512_set1_epi32(cut < (int64_t)INT32_MIN ? INT32_MIN : (int32_t)cut);
        for (; r + 16 <= c1; r += 16) {
            __mmask16 m = _mm512_cmp_epi32_mask(_mm512_loadu_si512(p32 + r), vcut, _MM_CMPINT_NLT);
            if (__builtin_expect(m != 0, 0)) {
                __m512i k = _mm512_sub_epi32(_mm512_loadu_si512(off + r + 1), _mm512_loadu_si512(off + r));
                m = _mm512_mask_cmp_epi32_mask(m, k, vklo, _MM_CMPINT_NLT);
                m = _mm512_mask_cmp_epi32_mask(m, k, vkhi, _MM_CMPINT_LE);
                __m512i idx = _mm512_add_epi32(iota, _mm512_set1_epi32((int32_t)r));
                _mm512_storeu_si512(cand + nc, _mm512_maskz_compress_epi32(m, idx));
                nc += _mm_popcnt_u32(m);
            }
        }
    }
#endif
    if (nocut) {
        for (; r < c1; r++) {
            int32_t k = off[r + 1] - off[r];
            cand[nc] = (uint32_t)r;
            nc += (k >= klo) & (k <= khi);
        }
    } else {
        for (; r < c1; r++) {
            int32_t k = off[r + 1] - off[r];
            cand[nc] = (uint32_t)r;
            nc += (k >= klo) & (k <= khi) & ((int64_t)price[r] >= cut);
        }
    }
    return nc;
}

template <class TP, class TQ>
static void g_worker(Fast& f, int tid) {
    TopK& tk = ((TopK*)f.per_thread)[tid];
    const int32_t* off = f.off;
    const TP* price = (const TP*)f.price;
    const TQ* q = (const TQ*)f.qty;
    const int64_t T = f.T;
    alignas(64) uint32_t cand[CHUNK + 16];
    for (;;) {
        int64_t m0 = f.next.fetch_add(f.morsel, std::memory_order_relaxed);
        if (m0 >= f.nrows) break;
        int64_t m1 = std::min(f.nrows, m0 + f.morsel);
        int64_t g = f.gcut.load(std::memory_order_relaxed);
        for (int64_t c0 = m0; c0 < m1; c0 += CHUNK) {
            int64_t c1 = std::min(m1, c0 + CHUNK);
            const int64_t cut = std::max(tk.cut, g);
            int nc = prefilter<TP>(off, price, c0, c1, cut, f.klo, f.khi, cand);
            for (int i = 0; i < nc; i++) {
                int64_t r = cand[i];
                const bool full = (tk.cut != INT64_MIN);                // this thread already holds 100 orders
                if (full && (int64_t)price[r] < tk.cut) continue;      // tk.cut rises inside the chunk
                int64_t sum = sum_range<TQ>(q, off[r], off[r + 1]);
                if (sum > T) {
                    // until the thread holds 100 orders the price column is not paged in: the few prices needed
                    // are read with pread (one small syscall instead of a page fault per qualifying order)
                    int64_t p = full ? (int64_t)price[r] : f.c_price->pget(r);
                    if (p < tk.cut) continue;
                    Ent en; en.sum = sum; en.price = p; en.row = r;
                    if (f.row_order) { en.tb1 = 0; en.tb2 = r; }
                    else { en.tb1 = f.c_odate->pget(r); en.tb2 = f.c_okey->pget(r); }
                    tk.offer(en);
                }
            }
        }
        if (tk.cut > g) {                                       // publish the local bound (monotone max)
            int64_t cur = f.gcut.load(std::memory_order_relaxed);
            while (tk.cut > cur && !f.gcut.compare_exchange_weak(cur, tk.cut, std::memory_order_relaxed)) { }
        }
    }
}

// ---- output: point reads for the <= 100 result rows (serial: concurrent pread()s on one file do not scale) ----
struct OutJob {
    const std::vector<Ent>* res;
    const adb::Column *okey, *odate, *crow, *ckey, *name;
    bool dense; int64_t base, crows;
    size_t nw;                                   // fixed name width (FixStr) or 0: names are read by the main thread
    bool bad = false;
    std::vector<int64_t> v_okey, v_date, v_crow, v_ckey;
    std::vector<char> names;
};
static void out_job(OutJob& j) {
    const size_t n = j.res->size();
    for (size_t i = 0; i < n; i++) {
        const int64_t r = (*j.res)[i].row;
        j.v_okey[i] = j.okey->pget(r);
        j.v_date[i] = j.odate->pget(r);
        int64_t cr = j.v_crow[i];
        if (j.crow) {
            cr = j.crow->pget(r);
            if (cr < 0 || cr >= j.crows) { j.bad = true; continue; }
            j.v_crow[i] = cr;
        }
        j.v_ckey[i] = j.dense ? j.base + cr : j.ckey->pget(cr);
        if (j.nw) j.name->pread_full(j.name->fd_v, &j.names[i * j.nw], j.nw, (uint64_t)cr * j.nw);
    }
}

typedef void (*WorkerFn)(Fast&, int);
template <class TP> static WorkerFn pick_gq(int qw) {
    switch (qw) {
        case 1: return &g_worker<TP, int8_t>;
        case 2: return &g_worker<TP, int16_t>;
        case 4: return &g_worker<TP, int32_t>;
        default: return &g_worker<TP, int64_t>;
    }
}
static WorkerFn pick_g(int pw, int qw) {
    switch (pw) {
        case 1: return pick_gq<int8_t>(qw);
        case 2: return pick_gq<int16_t>(qw);
        case 4: return pick_gq<int32_t>(qw);
        default: return pick_gq<int64_t>(qw);
    }
}
static WorkerFn pick_p1(int pw) {
    switch (pw) {
        case 1: return &p1_worker<int8_t>;
        case 2: return &p1_worker<int16_t>;
        case 4: return &p1_worker<int32_t>;
        default: return &p1_worker<int64_t>;
    }
}
static int64_t seed_dispatch(const Fast& f, int64_t rows16) {
    switch (f.pw) {
        case 1: return seed_cut<int8_t>((const int8_t*)f.price, rows16);
        case 2: return seed_cut<int16_t>((const int16_t*)f.price, rows16);
        case 4: return seed_cut<int32_t>((const int32_t*)f.price, rows16);
        default: return seed_cut<int64_t>((const int64_t*)f.price, rows16);
    }
}
static void fast_trampoline(void* c, int tid) { Fast* f = (Fast*)c; f->worker(*f, tid); }

// ------------------------------------------------------------------------------------------------------------
// main
// ------------------------------------------------------------------------------------------------------------
#ifndef FORCE_PATH
#define FORCE_PATH 0     // test builds: 1 = general path via l_orderkey_row, 2 = general path via hash tables,
#endif                   //              3 = fast path, route G only, 4 = fast path, always try route P first
#ifndef ROWS_PER_THREAD_G
#define ROWS_PER_THREAD_G 250000     // route G: offsets + quantities (6 threads at SF1, 32 from SF 5.3)
#endif
#ifndef ROWS_PER_THREAD_P
#define ROWS_PER_THREAD_P 750000     // route P: prices only (2 threads at SF1, 20 at SF10)
#endif

static int tune(const char* name, int dflt) {
#if defined(TIMING) || defined(TUNE)
    const char* e = getenv(name); if (e && *e) return atoi(e);
#else
    (void)name;
#endif
    return dflt;
}

int main(int argc, char** argv) {
#ifdef TIMING
    g_t = now_ms();
#endif
    if (argc != 4) { std::fprintf(stderr, "usage: %s <store_dir> <num_threads> <quantity_threshold>\n", argv[0]); return 2; }
    int nthreads = std::atoi(argv[2]);
    if (nthreads < 1) nthreads = 1;
    if (nthreads > 1024) nthreads = 1024;
    int64_t T;
    if (!parse_dec2(argv[3], T)) { std::fprintf(stderr, "q18: cannot convert \"%s\" to DECIMAL(15,2)\n", argv[3]); return 2; }

    adb::Store st(argv[1], false, true, {"orders", "lineitem", "customer"},
                  {"o_orderkey", "o_orderdate", "o_totalprice", "o_custkey", "l_quantity", "l_orderkey", "c_name", "c_custkey"});
    if (!st.has_table("orders") || !st.has_table("lineitem") || !st.has_table("customer")) PL_REFUSE("format.catalog_tables"), violated("catalog lacks orders/lineitem/customer");
    const adb::Table& O = st.table("orders");
    const adb::Table& L = st.table("lineitem");
    const adb::Table& C = st.table("customer");
    for (const char* c : {"o_orderkey", "o_orderdate", "o_totalprice", "o_custkey"}) if (!O.has(c)) PL_REFUSE("format.column_missing"), violated("orders column missing in catalog");
    for (const char* c : {"l_quantity", "l_orderkey"}) if (!L.has(c)) PL_REFUSE("format.column_missing"), violated("lineitem column missing in catalog");
    for (const char* c : {"c_name", "c_custkey"}) if (!C.has(c)) PL_REFUSE("format.column_missing"), violated("customer column missing in catalog");
    TMARK("catalog");

    // One group per orders row / one customer per order needs the primary keys (guaranteed by DATA.md, recorded
    // by the loader as facts).
    if (!PL_REQUIRE("pk_unique.orders", (O.fact_true("pk_unique") && O.fact("pk") == "o_orderkey"))) violated("orders.o_orderkey is not recorded as a unique primary key");
    if (!PL_REQUIRE("pk_unique.customer", (C.fact_true("pk_unique") && C.fact("pk") == "c_custkey"))) violated("customer.c_custkey is not recorded as a unique primary key");

    const adb::Column& c_okey = O.col("o_orderkey");
    const adb::Column& c_odate = O.col("o_orderdate");
    const adb::Column& c_price = O.col("o_totalprice");
    const adb::Column& c_qty = L.col("l_quantity");
    const adb::Column& c_name = C.col("c_name");
    const adb::Column& c_ckey = C.col("c_custkey");
    for (const adb::Column* c : {&c_okey, &c_odate, &c_price, &c_qty, &c_ckey})
        if (c->enc != adb::Enc::Int) PL_REFUSE("format.numeric_enc_int"), violated("a numeric column is not stored with enc=int");
    if (c_okey.n != O.rows || c_odate.n != O.rows || c_price.n != O.rows || c_qty.n != L.rows || c_name.n != C.rows || c_ckey.n != C.rows)
        PL_REFUSE("format.column_rows"), violated("column length differs from table rows");

    // customer of an order: resolved rowid column (fact fk_valid.o_custkey) or, failing that, a hash table
    const adb::Column* c_crow = nullptr;
    if (FORCE_PATH != 2 && O.fact_true("fk_valid.o_custkey")) {
        std::string nm = O.fact("fk_rowid.o_custkey");
        if (!nm.empty() && O.has(nm)) {
            const adb::Column& c = O.col(nm);
            if (c.enc == adb::Enc::Int && c.width == 4 && c.ref == "customer" && c.n == O.rows) c_crow = &c;
        }
    }

    if (PL_DECIDE("fk_valid.o_custkey", FORCE_PATH != 2 && O.fact_true("fk_valid.o_custkey"))) PL_DECIDE("fk_rowid.o_custkey", c_crow != nullptr);
    // orders -> lineitem CSR
    const adb::Column* c_off = nullptr;
    if ((FORCE_PATH == 0 || FORCE_PATH >= 3) && c_crow && O.fact_true("li_offsets") && L.fact_true("clustered_by_order") && O.has("li_offsets")) {
        const adb::Column& c = O.col("li_offsets");
        if (c.enc == adb::Enc::Int && c.width == 4 && c.n == O.rows + 1 && c.sorted && c.ref == "lineitem") {
            const int32_t* off = c.data<int32_t>();
            if (off[0] == 0 && (int64_t)off[O.rows] == L.rows) c_off = &c;
        }
    }
    if ((FORCE_PATH == 0 || FORCE_PATH >= 3) && c_crow && PL_DECIDE("li_offsets", O.fact_true("li_offsets")) &&
        PL_DECIDE("clustered_by_order", L.fact_true("clustered_by_order")) && PL_CHECK("format.li_offsets_present", O.has("li_offsets")))
        PL_CHECK("format.li_offsets_layout", c_off != nullptr);
    // int64 sums are exact iff |q| * rows cannot overflow (column min/max are recorded facts)
    bool q_small = false;
    if (c_qty.has_min && c_qty.has_max) {
        i128 a = c_qty.min < 0 ? -(i128)c_qty.min : (i128)c_qty.min, b = c_qty.max < 0 ? -(i128)c_qty.max : (i128)c_qty.max;
        q_small = (a > b ? a : b) * (i128)(L.rows + 1) < ((i128)1 << 62);
    }

    PL_DECIDE("minmax.arith_bound", q_small);
    std::vector<Ent> res;
    std::unordered_map<int64_t, int64_t> ckey2row;     // general path without o_custkey_row only
    static Pool pool;                                  // detached workers keep using it until _exit
    if (c_off && q_small && O.rows > 0) {
        // ---------------- fast path ----------------
        // sum over k lineitems <= k*qmax: the order can qualify only if k*qmax > T   (k >= 1: it has a lineitem)
        int64_t klo = 1, khi = INT32_MAX;
        const int64_t qmax = c_qty.max;
        if (qmax > 0) { if (T >= 0) klo = T / qmax + 1; }
        else if (qmax == 0) { if (T >= 0) khi = 0; }
        else { if (T >= 0) khi = 0; else khi = (-T - 1) / (-qmax); }
        PL_FAST("minmax.l_quantity");
        if (!(klo <= khi && klo <= INT32_MAX)) PL_FAST("plan.empty_result_shortcut");
        if (klo <= khi && klo <= INT32_MAX) {
            Fast f;
            f.T = T; f.nrows = O.rows;
            f.klo = (int32_t)klo; f.khi = (int32_t)std::min<int64_t>(khi, INT32_MAX);
            f.c_off = c_off; f.c_price = &c_price; f.c_qty = &c_qty; f.c_okey = &c_okey; f.c_odate = &c_odate;
            // fact: orders rows are stored in (o_orderdate, o_orderkey) order -> a tie on price is decided by the row
            f.row_order = (O.fact("order") == "o_orderdate,o_orderkey") && c_odate.sorted;
            PL_DECIDE("order.orders", f.row_order);
            f.morsel = 16384;
            // threads: starting one costs as much as scanning ~100k orders, so their number follows the table size
            const int nt_p = (int)std::min<int64_t>(nthreads, std::max<int64_t>(1, O.rows / tune("Q18_RPT_P", ROWS_PER_THREAD_P)));
            const int nt_g = (int)std::min<int64_t>(nthreads, std::max<int64_t>(1, O.rows / tune("Q18_RPT_G", ROWS_PER_THREAD_G)));
            c_price.map(); c_qty.map();                         // mapping is lazy: only touched pages cost
            c_okey.vfd(); c_odate.vfd();
            f.off = c_off->data<int32_t>();
            f.price = c_price.values; f.pw = c_price.width;
            f.qty = c_qty.values; f.qw = c_qty.width;
            PL_DECIDE("col_widths", f.qw == 2 && f.pw == 4);
            bool done = false;

            // Plan choice.  Route P needs 100 qualifying orders among the PM most expensive ones; qualifying
            // orders are the large ones, so that works when clearly more than 100 qualify.  Gate (a heuristic that
            // only affects speed): estimated number of qualifying orders >= max(4*LIMIT, sqrt(rows)/3).
            int64_t gate = 4 * LIMIT;
            { int64_t s = 0; while ((s + 1) * (s + 1) <= O.rows) s++; gate = std::max<int64_t>(gate, s / 3); }
#if defined(TIMING) || defined(TUNE)
            { const char* e = getenv("Q18_GATE"); if (e && *e) gate = atoll(e); }
#endif
            int64_t sampled = 0, hits = 0;
            if (f.row_order && FORCE_PATH != 3)
                sample_dispatch(f, std::min<int64_t>(O.rows, std::min<int64_t>(65536, std::max<int64_t>(8192, O.rows / 64))), gate, sampled, hits);
            TMARK("sample");
            if (FORCE_PATH == 4 ? f.row_order : (sampled > 0 && (i128)hits * O.rows >= (i128)gate * sampled)) {
                // ---- route P ----
                PL_FAST("plan.route_P");
                pool.ensure(nt_p, nthreads);
                const int nt = pool.nt;
                std::vector<TopM> tms((size_t)nt);
                f.per_thread = tms.data(); f.worker = pick_p1(f.pw);
                int64_t seed = INT64_MIN;
                const int64_t pre = (O.rows / 32) & ~(int64_t)15;       // prefix used for the seed cut
                if (pre >= 1024) seed = seed_dispatch(f, pre);
                std::vector<PR> top;
                int64_t bound = INT64_MIN;       // every order with price > bound is in `top`
                for (int attempt = 0; attempt < 2; attempt++) {
                    for (auto& tm : tms) { tm.cut = seed; tm.n = 0; }
                    f.next.store(0);
                    pool.run(fast_trampoline, &f);
                    top.clear(); bound = INT64_MIN;
                    for (auto& tm : tms) { top.insert(top.end(), tm.h, tm.h + tm.n); bound = std::max(bound, tm.cut); }
                    if ((int64_t)top.size() >= std::min<int64_t>(PM, O.rows) || seed == INT64_MIN) break;
                    seed = INT64_MIN;                                   // the seed was too high: exact pass without it
                }
                TMARK("P pass1");
                // Candidates = the PM best of `top` in output order (price DESC, row ASC), restricted to
                // price > bound.  They are a prefix of ALL orders in output order, so the qualifying ones among
                // them are a prefix of the answer.
                size_t keep = 0;
                for (size_t i = 0; i < top.size(); i++) if (top[i].price > bound || bound == INT64_MIN) top[keep++] = top[i];
                top.resize(keep);
                const bool all_rows = (bound == INT64_MIN);             // then `top` holds every orders row
                if (top.size() > (size_t)PM) {
                    std::nth_element(top.begin(), top.begin() + (PM - 1), top.end(), pr_better);
                    top.resize(PM);
                }
                std::sort(top.begin(), top.end(), pr_better);
                const bool complete = all_rows && (int64_t)top.size() == O.rows;   // nothing was cut off
                auto take = [&](size_t i, int64_t sum) {
                    Ent en; en.sum = sum; en.price = top[i].price; en.tb1 = 0; en.tb2 = top[i].row; en.row = top[i].row;
                    res.push_back(en);
                };
                for (size_t i = 0; i < top.size() && (int)res.size() < LIMIT; i++) {
                    int64_t sum;
                    if (eval_pread(f, top[i].row, sum)) take(i, sum);
                }
                done = ((int)res.size() == LIMIT) || complete;
#ifdef TIMING
                std::fprintf(stderr, "  [route P: threads=%d sampled=%lld hits=%lld cand=%zu found=%zu %s]\n", nt, (long long)sampled, (long long)hits, top.size(), res.size(), done ? "ok" : "FALLBACK");
#endif
                if (!done) res.clear();
                TMARK("P eval");
            }
            if (!done) {
                // ---- route G ----
                PL_FAST("plan.route_G");
                pool.ensure(nt_g, nthreads);
                const int nt = pool.nt;
                std::vector<TopK> tks((size_t)nt);
                f.per_thread = tks.data(); f.worker = pick_g(f.pw, f.qw);
                f.next.store(0); f.gcut.store(INT64_MIN);
                pool.run(fast_trampoline, &f);
#ifdef TIMING
                std::fprintf(stderr, "  [route G: threads=%d klo=%d khi=%d]\n", nt, f.klo, f.khi);
#endif
                TMARK("G scan");
                for (auto& tk : tks) res.insert(res.end(), tk.h, tk.h + tk.n);
            }
        }
    } else if (O.rows > 0) {
        // ---------------- general path (no CSR / wide sums): single-threaded, exact 128-bit sums ----------------
        PL_GENERAL("plan.general_path");
        std::vector<i128> sum((size_t)O.rows, 0);
        std::vector<uint8_t> has((size_t)O.rows, 0);
        const adb::Column* l_row = nullptr;
        if (FORCE_PATH != 2 && L.fact_true("fk_valid.l_orderkey")) {
            std::string nm = L.fact("fk_rowid.l_orderkey");
            if (!nm.empty() && L.has(nm)) {
                const adb::Column& c = L.col(nm);
                if (c.enc == adb::Enc::Int && c.ref == "orders" && c.n == L.rows) l_row = &c;
            }
        }
        PL_DECIDE("fk_valid.l_orderkey", l_row != nullptr);
        if (l_row) {
            for (int64_t i = 0; i < L.rows; i++) {
                int64_t r = l_row->get(i);
                if (r < 0 || r >= O.rows) PL_REFUSE("verify.rowid_range"), violated("l_orderkey_row out of range although fk_valid.l_orderkey=1");
                sum[(size_t)r] += c_qty.get(i); has[(size_t)r] = 1;
            }
        } else {
            const adb::Column& l_okey = L.col("l_orderkey");
            if (l_okey.enc != adb::Enc::Int || l_okey.n != L.rows) PL_REFUSE("format.numeric_enc_int"), violated("l_orderkey is not stored with enc=int");
            std::unordered_map<int64_t, int64_t> key2row;
            key2row.reserve((size_t)O.rows * 2);
            for (int64_t r = 0; r < O.rows; r++)
                if (!key2row.emplace(c_okey.get(r), r).second) PL_REFUSE("verify.pk_unique.orders"), violated("duplicate o_orderkey");
            for (int64_t i = 0; i < L.rows; i++) {
                auto it = key2row.find(l_okey.get(i));
                if (it == key2row.end()) continue;              // lineitem without an order: no join partner
                sum[(size_t)it->second] += c_qty.get(i); has[(size_t)it->second] = 1;
            }
        }
        const adb::Column& o_ckey = O.col("o_custkey");
        if (!c_crow) {
            if (o_ckey.enc != adb::Enc::Int || o_ckey.n != O.rows) PL_REFUSE("format.numeric_enc_int"), violated("o_custkey is not stored with enc=int");
            ckey2row.reserve((size_t)C.rows * 2);
            for (int64_t r = 0; r < C.rows; r++)
                if (!ckey2row.emplace(c_ckey.get(r), r).second) PL_REFUSE("verify.pk_unique.customer"), violated("duplicate c_custkey");
        }
        TopK tk;
        for (int64_t r = 0; r < O.rows; r++) {
            if (!has[(size_t)r] || !(sum[(size_t)r] > (i128)T)) continue;
            if (!c_crow && ckey2row.find(o_ckey.get(r)) == ckey2row.end()) continue;   // order without a customer
            Ent en; en.sum = sum[(size_t)r]; en.price = c_price.get(r); en.tb1 = c_odate.get(r); en.tb2 = c_okey.get(r); en.row = r;
            tk.offer(en);
        }
        res.insert(res.end(), tk.h, tk.h + tk.n);
    }

    // ---------------- merge, order, print (<= 100 rows: point reads with pread) ----------------
    std::sort(res.begin(), res.end(), better);
    if ((int)res.size() > LIMIT) res.resize(LIMIT);
    std::string out;
    if (!res.empty()) {
        const size_t n = res.size();
        OutJob oj;
        oj.res = &res; oj.okey = &c_okey; oj.odate = &c_odate; oj.crow = c_crow; oj.ckey = &c_ckey; oj.name = &c_name;
        oj.dense = C.fact_true("pk_dense") && C.has_fact("pk_base");   // key of customer row i = pk_base + i
        oj.base = C.fact_i64("pk_base"); oj.crows = C.rows;
        oj.nw = (c_name.enc == adb::Enc::FixStr && c_name.width > 0) ? (size_t)c_name.width : 0;
        PL_DECIDE("pk_dense.customer", oj.dense);
        PL_DECIDE("enc.c_name", oj.nw != 0);
        oj.v_okey.resize(n); oj.v_date.resize(n); oj.v_crow.resize(n); oj.v_ckey.resize(n);
        oj.names.resize(n * oj.nw);
        c_okey.vfd(); c_odate.vfd(); c_ckey.vfd(); c_name.vfd();
        if (c_crow) c_crow->vfd();
        else for (size_t i = 0; i < n; i++) oj.v_crow[i] = ckey2row.find(O.col("o_custkey").get(res[i].row))->second;
        out_job(oj);
        if (oj.bad) PL_REFUSE("verify.rowid_range"), violated("o_custkey_row out of range although fk_valid.o_custkey=1");
        // the rows about to be printed must be in ORDER BY order with their real dates and keys (cheap check of
        // the row-order fact on exactly the rows where it was used)
        for (size_t i = 1; i < n; i++) {
            const bool ok = res[i - 1].price > res[i].price ||
                            (res[i - 1].price == res[i].price &&
                             (oj.v_date[i - 1] < oj.v_date[i] || (oj.v_date[i - 1] == oj.v_date[i] && oj.v_okey[i - 1] < oj.v_okey[i])));
            if (!ok) PL_REFUSE("verify.order.orders"), violated("orders rows are not in (o_orderdate, o_orderkey) order although the catalog says so");
        }
        out.reserve(n * (96 + oj.nw));
        for (size_t i = 0; i < n; i++) {
            const Ent& e = res[i];
            char buf[256]; char* o = buf;
            if (oj.nw) out.append(&oj.names[i * oj.nw], oj.nw); else out += c_name.pstr(oj.v_crow[i]);
            *o++ = '|'; o = put_i64(o, oj.v_ckey[i]);
            *o++ = '|'; o = put_i64(o, oj.v_okey[i]);
            *o++ = '|'; o = put_date(o, (int32_t)oj.v_date[i]);
            *o++ = '|'; o = put_dec2(o, e.price);
            *o++ = '|'; o = put_dec2(o, e.sum);
            *o++ = '\n';
            out.append(buf, (size_t)(o - buf));
        }
    }
    TMARK("output");
    write_all(1, out.data(), out.size());
    TMARK("write");
    _exit(0);   // skip munmap / destructors: the kernel tears the mappings down faster
}
