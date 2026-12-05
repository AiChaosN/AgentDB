// q18.cpp -- TPC-H Q18 template (large-volume customers), parameter $1 = quantity threshold DECIMAL(15,2).
// Usage: ./q18 <store_dir> <num_threads> <threshold>
//
// Plan: the IN-subquery and the outer GROUP BY both aggregate exactly the lineitems of one order
// (o_orderkey unique, one customer per order), so the answer is: every order with >= 1 lineitem whose
// sum(l_quantity) > T, top 100 by (o_totalprice DESC, o_orderdate, o_orderkey).
//  * fast path (fact orders.li_offsets=1 + CSR sanity checks): order-at-a-time over the CSR li_offsets,
//    one shared top-100; an order is skipped on its price alone once the top-100 is full and the price is
//    below its worst; otherwise on its line count (n * max(l_quantity) <= T); survivors are summed with one
//    AVX-512 masked 16-byte load + madd (<= 8 lines) or a scalar loop.
//  * general path: scatter-add l_quantity by l_orderkey_row (unresolved rows = -1 skipped) into per-order arrays.
#include "store_lazy.h"   // copy of the published store.h + lazy per-column mapping
#include "../../pathlog.h"   // [pathlog] instrumentation: PATH lines on stderr

#include <immintrin.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <climits>
#include <cmath>
#include <cstdio>
#include <string>
#include <type_traits>
#include <functional>
#include <pthread.h>
#include <vector>

static constexpr int K = 100;
#ifndef BYTES_PER_T2
#define BYTES_PER_T2 409600.0
#endif
#ifndef CHUNK_ORDERS
#define CHUNK_ORDERS 16384
#endif

[[noreturn]] static void violated(const char* what) {
    std::fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    std::exit(3);
}

// CAST(<string> AS DECIMAL(15,2)) -> hundredths, DuckDB style: surrounding whitespace, sign, optional
// exponent, rounding half away from zero on the first dropped digit. Out-of-range values saturate.
static int64_t parse_decimal(const char* s) {
    while (*s == ' ' || *s == '\t' || *s == '\n') s++;
    bool neg = false;
    if (*s == '+' || *s == '-') { neg = *s == '-'; s++; }
    std::string digits; int point = -1;   // digits without '.', point = number of integer digits
    for (; *s; s++) {
        if (*s >= '0' && *s <= '9') digits.push_back(*s);
        else if (*s == '.' && point < 0) point = (int)digits.size();
        else break;
    }
    if (point < 0) point = (int)digits.size();
    long exp10 = 0;
    if (*s == 'e' || *s == 'E') { exp10 = std::strtol(s + 1, nullptr, 10); exp10 = std::max(-100000L, std::min(100000L, exp10)); }
    point += (int)exp10;                    // decimal point position after the exponent
    // value = 0.d0d1d2... * 10^point ; we want round(value * 100)
    int keep = point + 2;                   // number of leading digits forming the integer part of value*100
    __int128 v = 0; bool sat = false;
    for (int i = 0; i < keep; i++) {
        int d = i < (int)digits.size() ? digits[i] - '0' : 0;
        v = v * 10 + d;
        if (v > (__int128)INT64_MAX) { sat = true; break; }
    }
    if (!sat && keep >= 0 && keep < (int)digits.size() && digits[keep] >= '5') v += 1;
    if (sat || v > (__int128)INT64_MAX) v = INT64_MAX;
    return neg ? -(int64_t)v : (int64_t)v;
}

struct Cand { int64_t price; int64_t date; int64_t okey; int64_t row; int64_t sum; };
static inline bool better(const Cand& a, const Cand& b) {
    if (a.price != b.price) return a.price > b.price;
    if (a.date != b.date) return a.date < b.date;
    return a.okey < b.okey;
}

struct alignas(64) TopK {
    std::vector<Cand> h;   // max-heap w.r.t. better() => h.front() is the worst kept candidate
    int64_t worst_price = INT64_MIN;
    TopK() { h.reserve(K + 1); }
    inline bool may_enter(int64_t price) const { return (int)h.size() < K || price >= worst_price; }
    void push(const Cand& c) {
        if ((int)h.size() < K) {
            h.push_back(c); std::push_heap(h.begin(), h.end(), better);
        } else {
            if (!better(c, h.front())) return;
            std::pop_heap(h.begin(), h.end(), better); h.back() = c; std::push_heap(h.begin(), h.end(), better);
        }
        if ((int)h.size() == K) worst_price = h.front().price;
    }
};

// One top-100 shared by all threads (spinlock; pushes are rare once it is full). `worst` = price of the
// current 100th entry, INT64_MIN while fewer than 100: any order with a lower price can be skipped.
struct GlobalTop {
    std::atomic<int64_t> worst{INT64_MIN};
    std::atomic<bool> busy{false};
    TopK tk;
    inline int64_t cutoff() const { return worst.load(std::memory_order_relaxed); }
    void push(const Cand& c) {
        while (busy.exchange(true, std::memory_order_acquire)) _mm_pause();
        tk.push(c);
        if ((int)tk.h.size() == K) worst.store(tk.worst_price, std::memory_order_relaxed);
        busy.store(false, std::memory_order_release);
    }
};

static void put_dec(std::string& o, int64_t v) {
    char b[32]; int n = 0; bool neg = v < 0;
    unsigned long long u = neg ? 0ULL - (unsigned long long)v : (unsigned long long)v;
    unsigned long long ip = u / 100, fp = u % 100;
    if (neg) o.push_back('-');
    do { b[n++] = char('0' + ip % 10); ip /= 10; } while (ip);
    while (n) o.push_back(b[--n]);
    o.push_back('.'); o.push_back(char('0' + fp / 10)); o.push_back(char('0' + fp % 10));
}

// Tree-spawned workers: worker t starts workers 2t+1 and 2t+2 (only while unclaimed chunks remain), runs
// body(t), then joins them. Stacks come from one anonymous mapping (no per-thread mmap/mprotect).
struct Spawner {
    int nt; const std::atomic<int64_t>* next; int64_t nchunks;
    std::function<void(int)> body;
    char* stacks; size_t ss;
};
static Spawner* g_sp = nullptr;
static void* tree_entry(void* a);
static void tree_run(int tid) {
    Spawner& sp = *g_sp;
    pthread_t ch[2]; int k = 0;
    for (int c = 2 * tid + 1; c <= 2 * tid + 2 && c < sp.nt; c++) {
        if (sp.next->load(std::memory_order_relaxed) >= sp.nchunks) break;
        pthread_attr_t at; pthread_attr_init(&at);
        pthread_attr_setstack(&at, sp.stacks + (size_t)c * sp.ss, sp.ss);
        if (pthread_create(&ch[k], &at, tree_entry, (void*)(intptr_t)c) == 0) k++;
        pthread_attr_destroy(&at);
    }
    sp.body(tid);
    for (int i = 0; i < k; i++) pthread_join(ch[i], nullptr);
}
static void* tree_entry(void* a) { tree_run((int)(intptr_t)a); return nullptr; }
// Runs body(tid) on up to nt threads (tid 0 = calling thread). Bodies pull chunks from `next` (< nchunks).
static void parallel(int nt, const std::atomic<int64_t>& next, int64_t nchunks, std::function<void(int)> body) {
    const size_t ss = 1 << 18;
    char* stacks = nullptr;
    if (nt > 1) {
        void* p = mmap(nullptr, ss * (size_t)nt, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
        if (p == MAP_FAILED) nt = 1; else stacks = (char*)p;
    }
    Spawner sp{nt, &next, nchunks, std::move(body), stacks, ss};
    g_sp = &sp;
    tree_run(0);
    g_sp = nullptr;
}

// Lanes i (0..15) with p[i] >= worst (orders whose price can still enter the shared top-100).
template <class P> static inline __mmask16 price_mask(const P* p, int64_t worst) {
    if (worst == INT64_MIN) return 0xFFFF;   // top-100 not full yet: everyone may enter, prices not read
    if constexpr (std::is_same<P, int32_t>::value) {
        if (worst <= INT32_MIN) return 0xFFFF;
        if (worst > INT32_MAX) return 0;
        return _mm512_cmpge_epi32_mask(_mm512_loadu_si512((const void*)p), _mm512_set1_epi32((int32_t)worst));
    } else {
        unsigned m = 0;
        for (int i = 0; i < 16; i++) m |= (unsigned)((int64_t)p[i] >= worst) << i;
        return (__mmask16)m;
    }
}

int main(int argc, char** argv) {
    if (argc < 4) { std::fprintf(stderr, "usage: %s <store_dir> <num_threads> <threshold>\n", argv[0]); return 2; }
    const int nthreads = std::max(1, std::atoi(argv[2]));
    const int64_t T = parse_decimal(argv[3]);

    adb::Store st(argv[1], false, /*lazy=*/true);
    const adb::Table& O = st.table("orders");
    const adb::Table& L = st.table("lineitem");
    const adb::Table& C = st.table("customer");
    if (!PL_REQUIRE("pk_unique.orders", O.fact_true("pk_unique"))) violated("orders.o_orderkey not verified unique (fact pk_unique)");
    if (!PL_REQUIRE("pk_unique.customer", C.fact_true("pk_unique"))) violated("customer.c_custkey not verified unique (fact pk_unique)");

    const adb::Column& qty = st.open("lineitem", "l_quantity");
    const adb::Column& price = st.open("orders", "o_totalprice");
    const adb::Column& odate = st.open("orders", "o_orderdate");
    const adb::Column& okey = st.open("orders", "o_orderkey");
    const adb::Column& ocust = st.open("orders", "o_custkey_row");
    const int64_t nO = O.rows, nL = L.rows;
    if (qty.enc != adb::Enc::Int || price.enc != adb::Enc::Int || okey.enc != adb::Enc::Int ||
        odate.enc != adb::Enc::Int || ocust.width != 4 || ocust.n != nO || qty.n != nL || price.n != nO ||
        okey.n != nO || odate.n != nO)
        PL_REFUSE("format.column_layout"), violated("unexpected column encoding");
    {   // int64 per-order sums cannot overflow: |sum| <= nL * max|q|
        unsigned __int128 m = (unsigned __int128)std::max(qty.max < 0 ? -(__int128)qty.max : (__int128)qty.max,
                                                          qty.min < 0 ? -(__int128)qty.min : (__int128)qty.min);
        if (!PL_REQUIRE("minmax.arith_bound", !(m * (unsigned __int128)std::max<int64_t>(nL, 1) > (unsigned __int128)INT64_MAX))) violated("sum(l_quantity) may overflow int64");
    }
    const int32_t* crow = ocust.data<int32_t>();

    GlobalTop top;
    auto consider = [&](int64_t r, int64_t s, int64_t p) {   // order r qualifies (sum s > T), price p
        if (p < top.cutoff()) return;
        if (crow[r] < 0) return;   // order without a customer: dropped by the inner join
        top.push(Cand{p, odate.get(r), okey.get(r), r, s});
    };

#ifdef FORCE_GENERAL
    const bool csr = false;
#else
    bool csr = O.fact_true("li_offsets") && O.has("li_offsets");
    if (csr) {
        const adb::Column& lo = st.open("orders", "li_offsets");
        csr = lo.enc == adb::Enc::Int && lo.width == 4 && lo.n == nO + 1 &&
              lo.data<int32_t>()[0] == 0 && lo.data<int32_t>()[nO] == nL;
    }
#endif
    PL_DECIDE("li_offsets", csr);
    // Threads: at most num_threads, tree-spawned only while unclaimed chunks remain (see parallel()).
    if (csr) {
        const int32_t* off = O.col("li_offsets").data<int32_t>();
        const int64_t CH = CHUNK_ORDERS;
        const int64_t nchunks = (nO + CH - 1) / CH;
        // Each thread owns a contiguous segment of chunks (threads fault in / stream disjoint regions of the
        // mapped files); when its own segment is exhausted it steals chunks from the following segments.
        // Thread count: cost model "spawn cost per thread vs. streamed bytes": nt ~ sqrt(bytes / BYTES_PER_T2)
        // (machine constant, measured: a thread costs ~15 us to start/join, the scan ~35 us per MB on one core).
        const double scan_bytes = (double)nO * 4 + (double)nL * qty.width + (double)nO * price.width;
        const int64_t nt_model = (int64_t)std::ceil(std::sqrt(scan_bytes / BYTES_PER_T2));
        const int nseg = (int)std::max<int64_t>(1, std::min<int64_t>(std::min<int64_t>(nthreads, nchunks), nt_model));
        struct alignas(64) Seg { std::atomic<int64_t> next; int64_t end; };
        std::vector<Seg> segs(nseg);
        for (int i = 0; i < nseg; i++) {
            segs[i].next.store(nchunks * i / nseg, std::memory_order_relaxed);
            segs[i].end = nchunks * (i + 1) / nseg;
        }
        std::atomic<int64_t> claimed{0};   // chunks handed out (spawn check in parallel())
        // Pruning bound: every l_quantity <= qty.max (column stat), so an order with n lines has sum <= n*qty.max
        // and can only qualify if n >= nmin. 16 orders at a time: n from two offset loads, lanes with n >= nmin and
        // (once the shared top-100 is full) price >= its worst price survive; only those are summed.
        int64_t nmin64 = 1;
        if (qty.max > 0) {
            int64_t d = T / qty.max; if ((T % qty.max != 0) && (T < 0)) d--;   // floor(T / qmax)
            nmin64 = d >= (int64_t)INT32_MAX ? (int64_t)INT32_MAX : d + 1;
        }
        const int32_t nmin = (int32_t)std::max<int64_t>(1, nmin64);
        PL_DECIDE("minmax.l_quantity", qty.max > 0);
        PL_DECIDE("col_widths", qty.width == 2 && price.width == 4);
        auto run = [&](auto qtag, auto ptag, int tid) {
            using Q = decltype(qtag); using P = decltype(ptag);
            const Q* q = qty.data<Q>(); const P* pr = price.data<P>();
            (void)tid;
            const __m512i vnmin = _mm512_set1_epi32(nmin);
            const __m512i lane = _mm512_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15);
            constexpr int64_t SUB = 2048;              // filter SUB orders, then sum the survivors
            alignas(64) int32_t cand[SUB + 16];
            auto one = [&](int64_t r) {                // exact sum of order r (n >= nmin >= 1 already known)
                const int64_t lo = off[r], hi = off[r + 1];
                int64_t s;
                if constexpr (sizeof(Q) == 2) {
                    // <= 8 lines and the 16-byte window inside one 4 KB page: masked load + madd (no
                    // masked-out lane can touch a different, possibly unmapped page); else scalar.
                    if ((uint64_t)(hi - lo) <= 8 && ((uintptr_t)(q + lo) & 4095) <= 4096 - 16) {
                        __m128i v = _mm_maskz_loadu_epi16((__mmask8)_bzhi_u32(0xFFu, (unsigned)(hi - lo)), q + lo);
                        __m128i w = _mm_madd_epi16(v, _mm_set1_epi16(1));
                        w = _mm_add_epi32(w, _mm_shuffle_epi32(w, 0x4E));
                        w = _mm_add_epi32(w, _mm_shuffle_epi32(w, 0xB1));
                        s = _mm_cvtsi128_si32(w);
                    } else {
                        s = 0; for (int64_t j = lo; j < hi; j++) s += q[j];
                    }
                } else {
                    s = 0; for (int64_t j = lo; j < hi; j++) s += q[j];
                }
                if (s > T) consider(r, s, (int64_t)pr[r]);
            };
            int k = 0;
            for (;;) {
                int64_t c = -1;
                for (; k < nseg; k++) {
                    Seg& sg = segs[(tid + k) % nseg];
                    if (sg.next.load(std::memory_order_relaxed) >= sg.end) continue;
                    int64_t x = sg.next.fetch_add(1, std::memory_order_relaxed);
                    if (x < sg.end) { c = x; break; }
                }
                if (c < 0) break;
                claimed.fetch_add(1, std::memory_order_relaxed);
                const int64_t a = c * CH, b = std::min(nO, a + CH);
                for (int64_t s0 = a; s0 < b; s0 += SUB) {
                    const int64_t s1 = std::min(b, s0 + SUB);
                    int nc = 0;
                    int64_t r = s0;
                    const int64_t wp = top.cutoff();     // INT64_MIN until the shared top-100 is full
                    for (; r + 16 <= s1; r += 16) {
                        __mmask16 m = 0xFFFF;
                        if (wp != INT64_MIN) {             // top-100 full: price first (offsets/qty rarely read)
                            m = price_mask<P>(pr + r, wp);
                            if (!m) continue;
                        }
                        __m512i o0 = _mm512_loadu_si512((const void*)(off + r));
                        __m512i o1 = _mm512_loadu_si512((const void*)(off + r + 1));
                        m &= _mm512_cmpge_epi32_mask(_mm512_sub_epi32(o1, o0), vnmin);
                        __m512i idx = _mm512_add_epi32(_mm512_set1_epi32((int32_t)(r - s0)), lane);
                        _mm512_storeu_si512((void*)(cand + nc), _mm512_maskz_compress_epi32(m, idx));
                        nc += __builtin_popcount((unsigned)m);
                    }
                    for (; r < s1; r++)
                        if (off[r + 1] - off[r] >= nmin) cand[nc++] = (int32_t)(r - s0);
                    for (int i = 0; i < nc; i++) one(s0 + cand[i]);
                }
            }
        };
        auto dispatch = [&](int tid) {
            auto withP = [&](auto qtag) {
                switch (price.width) {
                    case 1: run(qtag, int8_t{}, tid); break;
                    case 2: run(qtag, int16_t{}, tid); break;
                    case 4: run(qtag, int32_t{}, tid); break;
                    default: run(qtag, int64_t{}, tid); break;
                }
            };
            switch (qty.width) {
                case 1: withP(int8_t{}); break;
                case 2: withP(int16_t{}); break;
                case 4: withP(int32_t{}); break;
                default: withP(int64_t{}); break;
            }
        };
        parallel(nseg, claimed, nchunks, dispatch);
    } else {
        // General path: per-order sums by scatter-add over l_orderkey_row (-1 = lineitem without order: skipped).
        PL_GENERAL("plan.general_path");
        const adb::Column& lrow = st.open("lineitem", "l_orderkey_row");
        if (lrow.width != 4 || lrow.n != nL) PL_REFUSE("format.l_orderkey_row_layout"), violated("l_orderkey_row layout");
        const int32_t* lr = lrow.data<int32_t>();
        std::vector<std::atomic<int64_t>> sums(nO);
        std::vector<std::atomic<int32_t>> cnt(nO);
        for (int64_t i = 0; i < nO; i++) { sums[i].store(0, std::memory_order_relaxed); cnt[i].store(0, std::memory_order_relaxed); }
        const int64_t CH = 65536;
        int64_t nchunks = (nL + CH - 1) / CH;
        std::atomic<int64_t> next{0};
        auto work1 = [&](int) {
            std::vector<int64_t> buf(CH);
            for (;;) {
                int64_t c = next.fetch_add(1);
                if (c >= nchunks) break;
                int64_t a = c * CH, b = std::min(nL, a + CH);
                qty.decode(a, b - a, buf.data());
                for (int64_t i = a; i < b; i++) {
                    int32_t r = lr[i];
                    if (r < 0 || r >= nO) continue;
                    sums[r].fetch_add(buf[i - a], std::memory_order_relaxed);
                    cnt[r].fetch_add(1, std::memory_order_relaxed);
                }
            }
        };
        parallel(nthreads, next, nchunks, work1);
        const int64_t CH2 = 65536;
        int64_t nch2 = (nO + CH2 - 1) / CH2;
        std::atomic<int64_t> next2{0};
        auto work2 = [&](int tid) {
            (void)tid;
            for (;;) {
                int64_t c = next2.fetch_add(1);
                if (c >= nch2) break;
                int64_t a = c * CH2, b = std::min(nO, a + CH2);
                for (int64_t r = a; r < b; r++) {
                    if (cnt[r].load(std::memory_order_relaxed) == 0) continue;
                    int64_t s = sums[r].load(std::memory_order_relaxed);
                    if (s > T) consider(r, s, price.get(r));
                }
            }
        };
        parallel(nthreads, next2, nch2, work2);
    }

    std::vector<Cand> all = top.tk.h;   // <= K entries
    std::sort(all.begin(), all.end(), better);

    std::string out;
    if (!all.empty()) {
        const adb::Column& cname = st.open("customer", "c_name");
        // c_custkey of customer row cr: cr + pk_base when the loader verified a dense key (fact pk_dense=1),
        // otherwise read from the column.
        const bool dense = C.fact_true("pk_dense") && C.has_fact("pk_base") && C.fact("pk") == "c_custkey";
        PL_DECIDE("pk_dense.customer", dense);
        const int64_t base = dense ? C.fact_i64("pk_base") : 0;
        const adb::Column* ckey = dense ? nullptr : &st.open("customer", "c_custkey");
        out.reserve(all.size() * 96);
        char db[10];
        for (const Cand& c : all) {
            int64_t cr = crow[c.row];
            auto nm = cname.str(cr);
            out.append(nm.data(), nm.size()); out.push_back('|');
            out += std::to_string(dense ? cr + base : ckey->get(cr)); out.push_back('|');
            out += std::to_string(c.okey); out.push_back('|');
            adb::format_date((int32_t)c.date, db); out.append(db, 10); out.push_back('|');
            put_dec(out, c.price); out.push_back('|');
            put_dec(out, c.sum); out.push_back('\n');
        }
    }
    size_t w = 0;
    while (w < out.size()) { ssize_t k = ::write(1, out.data() + w, out.size() - w); if (k <= 0) _exit(1); w += (size_t)k; }
    _exit(0);   // skip destructors / munmaps
}
