// q03.cpp -- TPC-H Q3 template on an AgentDB store.
//   ./q03 <store_dir> <num_threads> <segment> <orderdate_bound> <shipdate_bound>
// SELECT l_orderkey, sum(l_extendedprice*(1-l_discount)) AS revenue, o_orderdate, o_shippriority
// FROM customer, orders, lineitem
// WHERE c_mktsegment=$1 AND c_custkey=o_custkey AND l_orderkey=o_orderkey
//   AND o_orderdate < $2 AND l_shipdate > $3
// GROUP BY l_orderkey, o_orderdate, o_shippriority ORDER BY revenue DESC, o_orderdate, l_orderkey LIMIT 10
#include "store_lazy.h"   // published store.h + column filter (see header)
#include "../../pathlog.h"   // [pathlog] instrumentation: PATH lines on stderr

#include <algorithm>
#include <atomic>
#include <climits>
#include <string>
#include <functional>
#include <immintrin.h>
#include <pthread.h>
#include <vector>

typedef __int128 i128;

[[noreturn]] static void violated(const char* what) {
    std::fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    std::exit(3);
}

// CAST(s AS DATE): [-]Y+-M{1,2}-D{1,2}
static bool parse_date(const char* s, int64_t& out) {
    const char* p = s;
    bool neg = false;
    if (*p == '-') { neg = true; p++; }
    auto num = [&](int maxd, int64_t& v) {
        int k = 0; v = 0;
        while (*p >= '0' && *p <= '9') { if (++k > maxd) return false; v = v * 10 + (*p - '0'); p++; }
        return k > 0;
    };
    int64_t y, m, d;
    if (!num(6, y) || *p++ != '-' || !num(2, m) || *p++ != '-' || !num(2, d)) return false;
    while (*p == ' ') p++;
    if (*p) return false;
    if (neg) y = -y;
    if (m < 1 || m > 12 || d < 1) return false;
    static const int md[12] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    bool leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    int64_t lim = md[m - 1] + (m == 2 && leap ? 1 : 0);
    if (d > lim) return false;
    out = adb::days_from_civil((int)y, (unsigned)m, (unsigned)d);
    return true;
}

struct Cand { i128 rev; int64_t date, key, row; };
static inline bool better(const Cand& a, const Cand& b) {
    if (a.rev != b.rev) return a.rev > b.rev;
    if (a.date != b.date) return a.date < b.date;
    return a.key < b.key;
}

static const int K = 10;
struct TopK {
    Cand c[K];
    int n = 0;
    i128 thr = (i128)1 << 126; // revenue threshold (minimum), set to -inf below
    TopK() { thr = -thr; }
    void offer(const Cand& x) {
        if (n == K && !better(x, c[K - 1])) return;
        int i = n < K ? n++ : K - 1;
        while (i > 0 && better(x, c[i - 1])) { c[i] = c[i - 1]; i--; }
        c[i] = x;
        if (n == K) thr = c[K - 1].rev;
    }
};

struct Ctx {
    // orders
    const int32_t* custrow; const int32_t* off;
    const adb::Column* od; const adb::Column* okey;
    int64_t ncust;
    // customer predicate: seg[custrow] == target
    const uint8_t* seg; uint8_t target;
    int64_t X;          // l_shipdate > X
    int64_t dlo, dhi;   // o_orderdate in [dlo, dhi) (only checked when CHECK_DATE)
};

// Process orders rows [a,b). Lineitem arrays are indexed [j - base].
template <bool CHECK_SHIP, bool CHECK_DATE, class Acc, class S, class E, class D>
static void run_orders(const Ctx& C, int64_t a, int64_t b, const S* ship, const E* ep, const D* disc, int64_t base,
                       TopK& tk) {
    const int32_t* cr = C.custrow; const int32_t* off = C.off; const uint8_t* seg = C.seg;
    const uint8_t tg = C.target; const uint64_t ncust = (uint64_t)C.ncust;
    const int64_t X = C.X;
    for (int64_t r = a; r < b; r++) {
        if (CHECK_DATE) { int64_t d = C.od->get(r); if (d < C.dlo || d >= C.dhi) continue; }
        uint64_t c = (uint64_t)(int64_t)cr[r];
        if (c >= ncust || seg[c] != tg) continue;
        int64_t s = off[r] - base, e = off[r + 1] - base;
        Acc acc = 0; int64_t cnt;
        if (CHECK_SHIP) {
            cnt = 0;
            for (int64_t j = s; j < e; j++) {
                bool q = (int64_t)ship[j] > X;
                acc += q ? (Acc)ep[j] * (Acc)(100 - (Acc)disc[j]) : (Acc)0;
                cnt += q;
            }
        } else {
            cnt = e - s;
            for (int64_t j = s; j < e; j++) acc += (Acc)ep[j] * (Acc)(100 - (Acc)disc[j]);
        }
        if (cnt > 0 && (i128)acc >= tk.thr) {
            Cand x{(i128)acc, C.od->get(r), C.okey->get(r), r};
            tk.offer(x);
        }
    }
}

// ---- threads: preallocated stacks (one mmap, no per-thread mmap) + 4-ary spawn tree (thread t starts 4t+1..4t+4).
// Threads are detached; the caller waits for completed work (not for thread exit) and the process ends with _exit.
// A thread only starts children while work is left, so late threads do not delay anything.
struct Pool {
    int T = 1; const std::function<void(int)>* f = nullptr;
    const std::atomic<int64_t>* next = nullptr; int64_t end = 0;   // spawn children only while *next < end
    char* stacks = nullptr; size_t ss = 0;
};
static Pool g_pool;
static void pool_node(int t);
static void* pool_body(void* a) { pool_node((int)(intptr_t)a); return nullptr; }
static void pool_node(int t) {
    Pool& P = g_pool;
    int inl[4], ni = 0;
    for (int k = 1; k <= 4; k++) {
        int64_t c = (int64_t)t * 4 + k;
        if (c >= P.T || P.next->load(std::memory_order_relaxed) >= P.end) break;
        bool ok = false;
        if (P.stacks) {
            pthread_attr_t at; pthread_attr_init(&at);
            pthread_attr_setstack(&at, P.stacks + (size_t)c * P.ss, P.ss);
            pthread_attr_setdetachstate(&at, PTHREAD_CREATE_DETACHED);
            pthread_t tid;
            ok = pthread_create(&tid, &at, pool_body, (void*)(intptr_t)c) == 0;
            pthread_attr_destroy(&at);
        }
        if (!ok) inl[ni++] = (int)c;   // could not start a thread: run that subtree here afterwards
    }
    (*P.f)(t);
    for (int i = 0; i < ni; i++) pool_node(inl[i]);
}
// Runs f(0..T-1) (f(0) on the calling thread). Returns when f(0) returns; the caller must itself wait until all
// claimed work is complete (done counter), other threads may still be alive.
static void run_threads(int T, const std::function<void(int)>& f, const std::atomic<int64_t>& next, int64_t end) {
    g_pool.T = T; g_pool.f = &f; g_pool.next = &next; g_pool.end = end; g_pool.ss = (size_t)512 << 10;
    void* m = T > 1 ? mmap(nullptr, g_pool.ss * (size_t)T, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE | MAP_STACK, -1, 0)
                    : MAP_FAILED;
    g_pool.stacks = m == MAP_FAILED ? nullptr : (char*)m;
    pool_node(0);
}

// Fast branch-free kernel (int16 shipdate, int32 extendedprice, int8 discount, int64 sums proven not to overflow):
// orders [a,b), lineitems [off[a], off[b]). Pass 1: prefix sums P (revenue) and Q (qualifying count) over the
// lineitems; pass 2: per order rev = P[e]-P[s], cnt = Q[e]-Q[s]. POS: every lineitem term is > 0 (column min/max
// stats), so cnt > 0 <=> rev > 0 and Q is not needed.
#ifdef FORCE_NOAVX
static const bool kNoAvx = true;    // test build: scalar kernels only
#else
static const bool kNoAvx = false;
#endif
template <bool CHECK_SHIP, bool POS>
__attribute__((noinline)) static void run_block_fast(const Ctx& C, int64_t a, int64_t b, const int16_t* ship, const int32_t* ep, const int8_t* disc,
                           std::vector<int64_t>& Pv, std::vector<int32_t>& Qv, TopK& tk) {
    const int32_t* off = C.off;
    const int64_t L0 = off[a], n = (int64_t)off[b] - L0;
    if ((int64_t)Pv.size() < n + 1) Pv.resize(n + 1);
    if (!POS && (int64_t)Qv.size() < n + 1) Qv.resize(n + 1);
    int64_t* P = Pv.data(); int32_t* Q = Qv.data();
    const int16_t* S = ship + L0; const int32_t* E = ep + L0; const int8_t* D = disc + L0;
    // shipdate > X as int32 compare (X clamped into int16 range +-1 keeps the predicate exact)
    const int32_t X = (int32_t)std::max<int64_t>(-40000, std::min<int64_t>(40000, C.X));
    int64_t acc = 0; int32_t qc = 0;
    P[0] = 0; if (!POS) Q[0] = 0;
    int64_t j0 = 0;
#ifdef __AVX512F__
    if (POS && !kNoAvx) {
        // 8 lineitems per step: v = ep*(100-disc) (vpmuldq), masked by shipdate > X, in-register inclusive scan + carry
        const __m512i vX = _mm512_set1_epi64(X), v100 = _mm512_set1_epi64(100), z = _mm512_setzero_si512();
        const __m512i last = _mm512_set1_epi64(7);
        __m512i carry = z;
        for (; j0 + 8 <= n; j0 += 8) {
            __m512i e = _mm512_cvtepi32_epi64(_mm256_loadu_si256((const __m256i*)(E + j0)));
            __m512i d = _mm512_cvtepi8_epi64(_mm_loadl_epi64((const __m128i*)(D + j0)));
            __m512i v = _mm512_mul_epi32(e, _mm512_sub_epi64(v100, d));
            if (CHECK_SHIP) {
                __m512i s = _mm512_cvtepi16_epi64(_mm_loadu_si128((const __m128i*)(S + j0)));
                v = _mm512_maskz_mov_epi64(_mm512_cmpgt_epi64_mask(s, vX), v);
            }
            v = _mm512_add_epi64(v, _mm512_alignr_epi64(v, z, 7));
            v = _mm512_add_epi64(v, _mm512_alignr_epi64(v, z, 6));
            v = _mm512_add_epi64(v, _mm512_alignr_epi64(v, z, 4));
            v = _mm512_add_epi64(v, carry);
            _mm512_storeu_si512((void*)(P + j0 + 1), v);
            carry = _mm512_permutexvar_epi64(last, v);
        }
        acc = P[j0];
    }
#endif
    for (int64_t j = j0; j < n; j++) {
        int64_t v = (int64_t)E[j] * (int64_t)(100 - (int32_t)D[j]);
        int32_t q = CHECK_SHIP ? (int32_t)((int32_t)S[j] > X) : 1;
        acc += v & -(int64_t)q;   // branch-free (a branch here mispredicts ~50% near the date bound)
        P[j + 1] = acc;
        if (!POS) { qc += q; Q[j + 1] = qc; }
    }
    const int32_t* cr = C.custrow + a; const int32_t* of = off + a; const uint8_t* seg = C.seg;
    const uint8_t tg = C.target; const uint32_t ncust = (uint32_t)C.ncust;
    int64_t thr = tk.n < K ? INT64_MIN : (int64_t)tk.thr;
    const int64_t m = b - a;
    int64_t i0 = 0;
#ifdef __AVX512F__
    if (POS && !kNoAvx) {
        // 8 orders per step. seg byte of customer c: 8-byte gather at seg + (c & ~7) (aligned, never crosses a page,
        // the page holding seg[c] is mapped) then shift out byte c & 7. P gathers only for matching customers.
        const __m512i vn = _mm512_set1_epi64(ncust), vtg = _mm512_set1_epi64(tg), vL0 = _mm512_set1_epi64(L0);
        const __m512i m7 = _mm512_set1_epi64(7), mff = _mm512_set1_epi64(0xff), z = _mm512_setzero_si512();
        __m512i vthr = _mm512_set1_epi64(thr);
        for (; i0 + 8 <= m; i0 += 8) {
            __m512i cc = _mm512_cvtepu32_epi64(_mm256_loadu_si256((const __m256i*)(cr + i0)));
            __mmask8 in = _mm512_cmplt_epu64_mask(cc, vn);
            __m512i g = _mm512_mask_i64gather_epi64(z, in, _mm512_andnot_si512(m7, cc), (const void*)seg, 1);
            __m512i by = _mm512_and_si512(_mm512_srlv_epi64(g, _mm512_slli_epi64(_mm512_and_si512(cc, m7), 3)), mff);
            __mmask8 ok = _mm512_mask_cmpeq_epi64_mask(in, by, vtg);
            if (!ok) continue;
            __m512i s = _mm512_sub_epi64(_mm512_cvtepi32_epi64(_mm256_loadu_si256((const __m256i*)(of + i0))), vL0);
            __m512i e = _mm512_sub_epi64(_mm512_cvtepi32_epi64(_mm256_loadu_si256((const __m256i*)(of + i0 + 1))), vL0);
            __m512i pe = _mm512_mask_i64gather_epi64(z, ok, e, (const void*)P, 8);
            __m512i ps = _mm512_mask_i64gather_epi64(z, ok, s, (const void*)P, 8);
            __m512i rev = _mm512_sub_epi64(pe, ps);
            __mmask8 f = _mm512_mask_cmpgt_epi64_mask(ok, rev, z);
            f = _mm512_mask_cmpge_epi64_mask(f, rev, vthr);
            if (__builtin_expect(f != 0, 0)) {
                alignas(64) int64_t rv[8];
                _mm512_store_si512((void*)rv, rev);
                for (int k = 0; k < 8; k++) {
                    if (!((f >> k) & 1) || rv[k] < thr) continue;
                    int64_t r = a + i0 + k;
                    tk.offer(Cand{(i128)rv[k], C.od->get(r), C.okey->get(r), r});
                    thr = tk.n < K ? INT64_MIN : (int64_t)tk.thr;
                }
                vthr = _mm512_set1_epi64(thr);
            }
        }
    }
#endif
    for (int64_t i = i0; i < m; i++) {
        uint32_t c = (uint32_t)cr[i];
        uint32_t in = c < ncust;
        uint32_t ok = in & (uint32_t)(seg[in ? c : 0] == tg);
        int64_t s = of[i] - L0, e = of[i + 1] - L0;
        int64_t rev = P[e] - P[s];
        uint32_t has = POS ? (uint32_t)(rev > 0) : (uint32_t)(Q[e] - Q[s] > 0);
        uint32_t f = ok & has & (uint32_t)(rev >= thr);
        __asm__("" : "+r"(f));   // keep the three conditions as data, one rarely-taken branch
        if (__builtin_expect(f, 0)) {
            int64_t r = a + i;
            tk.offer(Cand{(i128)rev, C.od->get(r), C.okey->get(r), r});
            thr = tk.n < K ? INT64_MIN : (int64_t)tk.thr;
        }
    }
}

static void print_rev(i128 v, std::string& o) {
    bool neg = v < 0;
    unsigned __int128 u = neg ? (unsigned __int128)(-(v + 1)) + 1 : (unsigned __int128)v;
    unsigned frac = (unsigned)(u % 10000); u /= 10000;
    char buf[64]; int k = 0;
    do { buf[k++] = char('0' + (unsigned)(u % 10)); u /= 10; } while (u);
    if (neg) o.push_back('-');
    while (k) o.push_back(buf[--k]);
    o.push_back('.');
    o.push_back(char('0' + frac / 1000)); o.push_back(char('0' + frac / 100 % 10));
    o.push_back(char('0' + frac / 10 % 10)); o.push_back(char('0' + frac % 10));
}

static int64_t lower_bound_col(const adb::Column& c, int64_t n, int64_t v) {
    int64_t a = 0, b = n;
    while (a < b) { int64_t m = a + (b - a) / 2; if (c.get(m) < v) a = m + 1; else b = m; }
    return a;
}

static bool parse_pair(const std::string& s, int64_t& lo, int64_t& hi) {
    auto k = s.find(',');
    if (k == std::string::npos) return false;
    char* e1; char* e2;
    lo = std::strtoll(s.c_str(), &e1, 10); hi = std::strtoll(s.c_str() + k + 1, &e2, 10);
    return e1 == s.c_str() + k && *e2 == 0 && k > 0;
}

// Sort the candidates, print the top K and end the process. Called from inside the scope that owns the worker state:
// detached threads that started late (and find no work) may still be running, so that scope must never be left.
[[noreturn]] static void emit_and_exit(std::vector<Cand>& res, const adb::Column& oprio) {
    std::sort(res.begin(), res.end(), better);
    if ((int)res.size() > K) res.resize(K);
    std::string out;
    for (const Cand& x : res) {
        out += std::to_string(x.key); out.push_back('|');
        print_rev(x.rev, out); out.push_back('|');
        char db[10]; adb::format_date((int32_t)x.date, db); out.append(db, 10); out.push_back('|');
        out += std::to_string(oprio.get(x.row)); out.push_back('\n');
    }
    std::fwrite(out.data(), 1, out.size(), stdout);
    std::fflush(stdout);
    _exit(0);
}

#ifdef TIMING
#include <chrono>
static double now_ms() { return std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now().time_since_epoch()).count(); }
static double T0 = now_ms();
static double TS[64][2];
#define TMARK(name) std::fprintf(stderr, "%-12s %.3f\n", name, now_ms() - T0)
#else
#define TMARK(name)
#endif
int main(int argc, char** argv) {
    if (argc != 6) { std::fprintf(stderr, "usage: %s <store_dir> <num_threads> <segment> <odate> <sdate>\n", argv[0]); return 1; }
    int nthreads = std::atoi(argv[2]); if (nthreads < 1) nthreads = 1;
    std::string segv = argv[3];
    int64_t d2, d3;
    if (!parse_date(argv[4], d2) || !parse_date(argv[5], d3)) { std::fprintf(stderr, "bad date parameter\n"); return 1; }

    TMARK("main");
    adb::Store st(argv[1], std::vector<std::string>{"customer.c_mktsegment", "orders.o_orderdate", "orders.o_orderkey",
        "orders.o_shippriority", "orders.o_custkey_row", "orders.li_offsets", "lineitem.l_shipdate", "lineitem.l_extendedprice",
        "lineitem.l_discount"});
    TMARK("store");
    const adb::Table& Cu = st.table("customer");
    const adb::Table& O = st.table("orders");
    const adb::Table& L = st.table("lineitem");

    // ---- facts the join relies on (guaranteed by DATA.md; checked) ----
    if (!PL_REQUIRE("pk_unique.orders", O.fact_true("pk_unique"))) violated("orders.pk_unique != 1 (o_orderkey groups need unique keys)");
    if (!PL_REQUIRE("fk_rowid.o_custkey", !(O.fact("fk_rowid.o_custkey") != "o_custkey_row" || !O.has("o_custkey_row")))) violated("orders.o_custkey_row missing");
    const adb::Column& ocr = O.col("o_custkey_row");
    if (ocr.enc != adb::Enc::Int || ocr.width != 4) PL_REFUSE("format.rowid_int32"), violated("o_custkey_row not int32");

    const adb::Column& od = O.col("o_orderdate");
    const adb::Column& okey = O.col("o_orderkey");
    const adb::Column& oprio = O.col("o_shippriority");
    const adb::Column& lship = L.col("l_shipdate");
    const adb::Column& lep = L.col("l_extendedprice");
    const adb::Column& ldisc = L.col("l_discount");
    for (const adb::Column* c : {&od, &okey, &oprio, &lship, &lep, &ldisc})
        if (c->enc != adb::Enc::Int) PL_REFUSE("format.numeric_enc_int"), violated("expected integer encoding for a numeric/date column");

    std::vector<Cand> res;

    // ---- customer predicate -> per-customer byte array + target value ----
    const adb::Column& mseg = Cu.col("c_mktsegment");
    const int64_t ncust = Cu.rows;
    std::vector<uint8_t> segbuf;
    const uint8_t* seg = nullptr; uint8_t target = 1;
    bool any_cust = true;
    PL_DECIDE("enc.c_mktsegment", mseg.enc == adb::Enc::Dict);
    if (mseg.enc == adb::Enc::Dict) {
        int64_t code = mseg.dict_find(segv);
        if (code < 0) any_cust = false;
        else if (mseg.width == 1) { seg = mseg.data<uint8_t>(); target = (uint8_t)code; }
        else {
            segbuf.assign(ncust + 8, 0);   // +8: the AVX kernel reads 8 aligned bytes around seg[c]
            const uint16_t* cc = mseg.data<uint16_t>();
            for (int64_t i = 0; i < ncust; i++) segbuf[i] = cc[i] == (uint16_t)code;
            seg = segbuf.data();
        }
    } else {
        segbuf.assign(ncust + 8, 0);   // +8: the AVX kernel reads 8 aligned bytes around seg[c]
        bool any = false;
        for (int64_t i = 0; i < ncust; i++) { segbuf[i] = mseg.str(i) == segv; any |= segbuf[i]; }
        seg = segbuf.data(); any_cust = any;
    }

    if (any_cust) {
        Ctx C;
        C.dlo = INT64_MIN; C.dhi = INT64_MAX;
        C.custrow = ocr.data<int32_t>(); C.od = &od; C.okey = &okey; C.ncust = ncust;
        C.seg = seg; C.target = target; C.X = d3;

        // spread fact: lo <= l_shipdate - o_orderdate <= hi for every lineitem
        int64_t sp_lo = 0, sp_hi = 0;
        bool have_spread = parse_pair(L.fact("spread.l_shipdate-o_orderdate"), sp_lo, sp_hi);
#ifdef FORCE_NOSPREAD
        have_spread = false;
#endif

        bool have_csr = O.fact_true("li_offsets") && O.has("li_offsets") && L.fact_true("fk_valid.l_orderkey");
#ifdef FORCE_NOCSR
        have_csr = false;
#endif
        if (PL_DECIDE("li_offsets", O.fact_true("li_offsets") && O.has("li_offsets"))) PL_DECIDE("fk_valid.l_orderkey", L.fact_true("fk_valid.l_orderkey"));
        if (have_csr) {
            const adb::Column& lo_c = O.col("li_offsets");
            if (lo_c.enc != adb::Enc::Int || lo_c.width != 4 || lo_c.n != O.rows + 1) PL_REFUSE("format.li_offsets_layout"), violated("li_offsets layout");
            C.off = lo_c.data<int32_t>();
            if ((int64_t)C.off[O.rows] != L.rows) PL_REFUSE("format.li_offsets_cover"), violated("li_offsets[n] != lineitem rows");
        }

        TMARK("seg");
        // order row ranges
        bool sorted = od.sorted;
#ifdef FORCE_UNSORTED
        sorted = false;
#endif
        int64_t r_lo = 0, r_mid = 0, r_hi = O.rows;   // [r_lo,r_mid): check shipdate; [r_mid,r_hi): all lineitems qualify
        if (sorted) {
            r_hi = lower_bound_col(od, O.rows, d2);
            r_lo = have_spread ? std::min(r_hi, lower_bound_col(od, O.rows, d3 + 1 - sp_hi)) : 0;
            r_mid = have_spread ? std::max(r_lo, std::min(r_hi, lower_bound_col(od, O.rows, d3 + 1 - sp_lo))) : r_hi;
        } else {
            C.dlo = have_spread ? d3 + 1 - sp_hi : INT64_MIN; C.dhi = d2;
            r_lo = 0; r_mid = O.rows; r_hi = O.rows;
        }

        // overflow bound for int64 accumulation of one order's revenue
        auto mabs = [](int64_t a, int64_t b) { return std::max(a < 0 ? -(i128)a : (i128)a, b < 0 ? -(i128)b : (i128)b); };
        i128 bound = mabs(lep.min, lep.max) * mabs(100 - ldisc.min, 100 - ldisc.max) * (i128)std::max<int64_t>(L.rows, 1);
        bool small = bound < ((i128)1 << 62);
        bool fastw = small && lship.width == 2 && lep.width == 4 && ldisc.width == 1;
#ifdef FORCE_GENERIC
        fastw = false;
#endif

        if (have_csr) {
            std::vector<TopK> tks;
            int64_t work = (int64_t)C.off[r_hi] - (int64_t)C.off[r_lo];
            // threads: >= MINW lineitems each, at most one per physical core (the scan is DRAM/page-fault bound;
            // SMT siblings only added spawn cost and contention in measurements), at most num_threads.
            const int64_t MINW = 65536;
            long hw = sysconf(_SC_NPROCESSORS_ONLN);
            int64_t cap = std::max<int64_t>(1, hw > 1 ? hw / 2 : 1);
            int T = (int)std::min<int64_t>(std::min<int64_t>(nthreads, cap), std::max<int64_t>(1, work / MINW));
            const int64_t DIV = 4;
            // big contiguous morsels (DIV per thread): threads fault disjoint page ranges (less kernel contention)
            const int64_t G = std::max<int64_t>(2048, (r_hi - r_lo + T * DIV - 1) / (T * DIV));
            const int64_t SUB = 4096;   // generic path: decode at most SUB orders' lineitems at a time
            const int64_t SUBF = 2048;  // fast path: orders per prefix-sum block (P buffer stays in L1/L2)
            // every revenue term ep*(100-disc) > 0 (column stats) => an order has a qualifying lineitem iff its sum > 0
            bool pos = lep.min > 0 && ldisc.max < 100;
#ifdef FORCE_NOPOS
            pos = false;
#endif
            PL_DECIDE("sorted.o_orderdate", sorted);
            PL_DECIDE("spread.l_shipdate-o_orderdate", have_spread);
            { const bool pl_w = lship.width == 2 && lep.width == 4 && ldisc.width == 1;
              PL_DECIDE("col_widths", pl_w);
              if (pl_w) PL_DECIDE("minmax.arith_bound", small);
              if (fastw && sorted) PL_DECIDE("minmax.positive_terms", pos); }
            std::atomic<int64_t> next{r_lo};
            std::atomic<int64_t> done{0};
            tks.resize(T);
            TMARK("prespawn");
#ifdef TIMING
            std::fprintf(stderr, "r_lo %ld r_mid %ld r_hi %ld li %ld T %d G %ld fastw %d pos %d\n", (long)r_lo, (long)r_mid, (long)r_hi, (long)work, T, (long)G, (int)fastw, (int)pos);
#endif
            std::function<void(int)> worker = [&](int t) {
#ifdef TIMING
                TS[t][0] = now_ms() - T0;
#endif
                TopK& tk = tks[t];
                std::vector<int64_t> bs, be, bd, Pv;
                std::vector<int32_t> Qv;
                for (;;) {
                    int64_t a0 = next.fetch_add(G, std::memory_order_relaxed);
                    if (a0 >= r_hi) break;
                    int64_t b0 = std::min(r_hi, a0 + G);
                    if (fastw) {
                        const int16_t* S = lship.data<int16_t>(); const int32_t* E = lep.data<int32_t>(); const int8_t* D = ldisc.data<int8_t>();
                        if (sorted) {
                            for (int64_t a = a0; a < b0; a += SUBF) {
                                int64_t b = std::min(b0, a + SUBF);
                                int64_t m = std::max(a, std::min(b, r_mid));   // [a,m): check shipdate, [m,b): all qualify
                                if (pos) {
                                    if (a < m) run_block_fast<true, true>(C, a, m, S, E, D, Pv, Qv, tk);
                                    if (m < b) run_block_fast<false, true>(C, m, b, S, E, D, Pv, Qv, tk);
                                } else {
                                    if (a < m) run_block_fast<true, false>(C, a, m, S, E, D, Pv, Qv, tk);
                                    if (m < b) run_block_fast<false, false>(C, m, b, S, E, D, Pv, Qv, tk);
                                }
                            }
                        } else run_orders<true, true, int64_t>(C, a0, b0, S, E, D, 0, tk);
                    } else {
                        for (int64_t a = a0; a < b0; a += SUB) {
                            int64_t b = std::min(b0, a + SUB);
                            int64_t base = C.off[a], cnt = (int64_t)C.off[b] - base;
                            if ((int64_t)bs.size() < cnt) { bs.resize(cnt); be.resize(cnt); bd.resize(cnt); }
                            lship.decode(base, cnt, bs.data()); lep.decode(base, cnt, be.data()); ldisc.decode(base, cnt, bd.data());
                            if (sorted) {
                                int64_t m = std::max(a, std::min(b, r_mid));
                                if (a < m) run_orders<true, false, i128>(C, a, m, bs.data(), be.data(), bd.data(), base, tk);
                                if (m < b) run_orders<false, false, i128>(C, m, b, bs.data(), be.data(), bd.data(), base, tk);
                            } else run_orders<true, true, i128>(C, a, b, bs.data(), be.data(), bd.data(), base, tk);
                        }
                    }
                    done.fetch_add(b0 - a0, std::memory_order_release);   // publishes tk updates of this morsel
                }
#ifdef TIMING
                TS[t][1] = now_ms() - T0;
#endif
            };
#ifdef TIMING
            for (int rep = getenv("XREP") ? atoi(getenv("XREP")) : 0; rep > 0; rep--) {
                double t0 = now_ms();
                next = r_lo; done = 0; for (auto& tk : tks) tk = TopK();
                worker(0);
                std::fprintf(stderr, "rep %.3f ms\n", now_ms() - t0);
                next = r_lo; done = 0; for (auto& tk : tks) tk = TopK();
            }
#endif
            run_threads(T, worker, next, r_hi);
            while (done.load(std::memory_order_acquire) < r_hi - r_lo) __builtin_ia32_pause();
            TMARK("joined");
#ifdef TIMING
            for (int t = 0; t < T; t++) std::fprintf(stderr, "  thr %2d start %.3f end %.3f\n", t, TS[t][0], TS[t][1]);
#endif
            for (auto& tk : tks) for (int i = 0; i < tk.n; i++) res.push_back(tk.c[i]);
            emit_and_exit(res, oprio);   // never leaves this scope (late threads may still read next/worker/tks)
        } else {
            // General path without CSR offsets: scan lineitem, join through l_orderkey_row (-1 = unresolved).
            PL_GENERAL("plan.general_path");
            adb::Store st2(argv[1], std::vector<std::string>{"lineitem.l_orderkey_row"});
            const adb::Table& L2 = st2.table("lineitem");
            if (!L2.has("l_orderkey_row")) PL_REFUSE("format.l_orderkey_row_missing"), violated("lineitem.l_orderkey_row missing");
            const adb::Column& lor = L2.col("l_orderkey_row");
            if (lor.enc != adb::Enc::Int || lor.width != 4) PL_REFUSE("format.rowid_int32"), violated("l_orderkey_row not int32");
            const int32_t* rr = lor.data<int32_t>();
            std::vector<i128> sum(O.rows, 0);
            std::vector<uint8_t> hit(O.rows, 0), ook(O.rows, 0);
            const int32_t* cr = C.custrow;
            for (int64_t r = 0; r < O.rows; r++) {
                int64_t d = od.get(r); uint64_t c = (uint64_t)(int64_t)cr[r];
                ook[r] = d < d2 && c < (uint64_t)ncust && seg[c] == target;
            }
            for (int64_t j = 0; j < L.rows; j++) {
                int64_t r = rr[j];
                if (r < 0 || r >= O.rows || !ook[r] || lship.get(j) <= d3) continue;
                sum[r] += (i128)lep.get(j) * (i128)(100 - ldisc.get(j));
                hit[r] = 1;
            }
            TopK tk;
            for (int64_t r = 0; r < O.rows; r++)
                if (hit[r]) tk.offer(Cand{sum[r], od.get(r), okey.get(r), r});
            for (int i = 0; i < tk.n; i++) res.push_back(tk.c[i]);
            emit_and_exit(res, oprio);
        }
    }
    PL_FAST("plan.empty_result_shortcut");
    emit_and_exit(res, oprio);   // no customer has segment $1: empty result
}
