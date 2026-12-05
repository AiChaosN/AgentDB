// q03.cpp -- TPC-H Q3 on an AgentDB store (see REPORT.md for the plan and the facts relied on).
//
//   SELECT l_orderkey, sum(l_extendedprice*(1-l_discount)) AS revenue, o_orderdate, o_shippriority
//   FROM customer, orders, lineitem
//   WHERE c_mktsegment='BUILDING' AND c_custkey=o_custkey AND l_orderkey=o_orderkey
//     AND o_orderdate < DATE '1995-03-15' AND l_shipdate > DATE '1995-03-15'
//   GROUP BY l_orderkey, o_orderdate, o_shippriority ORDER BY revenue DESC, o_orderdate LIMIT 10;
//
// Usage: ./q03 <store_dir> <num_threads>
#include "store.h"   // local copy of published/store.h + selective-mapping constructor

#include <algorithm>
#include <atomic>
#include <climits>
#include <functional>
#include <string>
#include <pthread.h>
#include <vector>
#if defined(__AVX512F__)
#include <immintrin.h>
#endif

#ifdef TIMING
#include <chrono>
static auto t_start = std::chrono::steady_clock::now();
#define TIMEPOINT(s) std::fprintf(stderr, "%-8s %.3f ms\n", s, std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t_start).count())
#else
#define TIMEPOINT(s)
#endif

// Test-only switches (-DT_GENERIC=1 etc.) that force the general code paths on a store where the facts hold.
#ifndef T_NOSPREAD
#define T_NOSPREAD 0
#endif
#ifndef T_NOCSR
#define T_NOCSR 0
#endif
#ifndef T_UNSORTED
#define T_UNSORTED 0
#endif
#ifndef T_GENERIC
#define T_GENERIC 0
#endif
#ifndef T_NOAVX
#define T_NOAVX 0
#endif

namespace {

constexpr int K = 10;                                // LIMIT 10
constexpr int32_t DATE_X = adb::date("1995-03-15");  // both date literals of the query
using i128 = __int128;

[[noreturn]] void violated(const char* what) {
    std::fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    std::fflush(stderr);
    std::_Exit(3);
}

// One result group = one orders row (o_orderkey unique => l_orderkey/o_orderdate/o_shippriority determined by it).
struct Cand {
    i128 rev;
    int64_t date;
    int64_t key;   // o_orderkey (= l_orderkey); deterministic last tie-breaker
    int64_t row;   // orders row
};
// ORDER BY revenue DESC, o_orderdate ASC (then l_orderkey ASC for determinism)
inline bool better(const Cand& a, const Cand& b) {
    if (a.rev != b.rev) return a.rev > b.rev;
    if (a.date != b.date) return a.date < b.date;
    return a.key < b.key;
}

struct alignas(64) TopK {
    Cand c[K];
    int n = 0;
    // true if a candidate with this (rev,date) could enter (key unknown yet -> optimistic on ties)
    bool may_enter(i128 rev, int64_t date) const {
        if (n < K) return true;
        const Cand& w = c[K - 1];
        return rev > w.rev || (rev == w.rev && date <= w.date);
    }
    void insert(const Cand& x) {
        if (n == K && !better(x, c[K - 1])) return;
        int i = n < K ? n++ : K - 1;
        while (i > 0 && better(x, c[i - 1])) { c[i] = c[i - 1]; i--; }
        c[i] = x;
    }
};

// Value accessors: raw narrow array (fast path) or generic Column::get (any width).
template <class T> struct Arr {
    const T* p;
    int64_t operator[](int64_t i) const { return (int64_t)p[i]; }
};
struct Gen {
    const adb::Column* c;
    int64_t operator[](int64_t i) const { return c->get(i); }
};

struct Ctx {
    int64_t dlo, dhi;        // o_orderdate in [dlo, dhi)
    int64_t ship_gt;         // l_shipdate > ship_gt
    int64_t seg_code;        // dictionary code of 'BUILDING' in c_mktsegment
    uint64_t ncust;          // customer rows (rowid bound check)
    const int32_t* li_off;   // orders.li_offsets
    const adb::Column* okey; // o_orderkey (read only for candidates)
};

// Process orders rows [rlo, rhi): order-at-a-time join with its contiguous lineitem range.
template <class Acc, class OD, class OCR, class SEG, class SD, class EP, class DC>
void kernel(const Ctx& x, int64_t rlo, int64_t rhi, OD od, OCR ocr, SEG seg, SD sd, EP ep, DC dc, TopK& top) {
    const int32_t* off = x.li_off;
    for (int64_t r = rlo; r < rhi; r++) {
        const int64_t d = od[r];
        if (d < x.dlo || d >= x.dhi) continue;
        const int64_t cr = ocr[r];
        if ((uint64_t)cr >= x.ncust) continue;           // unresolved FK (-1) -> no join partner
        if (seg[cr] != x.seg_code) continue;
        const int64_t b = off[r], e = off[r + 1];
        Acc s = 0;
        bool any = false;
        for (int64_t j = b; j < e; j++) {
            if (sd[j] > x.ship_gt) {
                any = true;
                s += (Acc)ep[j] * (Acc)(100 - dc[j]);
            }
        }
        if (any && top.may_enter((i128)s, d)) top.insert(Cand{(i128)s, d, x.okey->get(r), r});
    }
}

#if defined(__AVX512F__) && defined(__AVX512BW__) && defined(__AVX512VL__) && defined(__AVX512DQ__)
#define HAVE_AVX512 1
// Fast path for the usual physical types (o_orderdate sorted => no date test inside [rlo,rhi); c_mktsegment dict u8;
// l_shipdate int16, l_extendedprice int32, l_discount int8; int64 sums proven exact from column min/max).
struct FastIn {
    const int32_t* ocr; const uint8_t* seg; const int16_t* od; const int16_t* sd; const int32_t* ep; const int8_t* dc;
    const int32_t* off; uint32_t ncust; int32_t code; int16_t ship_gt; const adb::Column* okey;
};
void kernel_fast(const FastIn& f, int64_t a, int64_t b, TopK& top, int32_t* list) {
    // Phase A: orders rows of the chunk whose customer is in the segment (gather + compress, no branches).
    // The 4-byte gather at seg+cr may read up to 3 bytes past the last code: main() guarantees they are mapped.
    const __m512i iota = _mm512_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15);
    const __m512i ncv = _mm512_set1_epi32((int)f.ncust), codev = _mm512_set1_epi32(f.code), ff = _mm512_set1_epi32(0xFF);
    int64_t cnt = 0, r = a;
    for (; r + 16 <= b; r += 16) {
        __m512i cr = _mm512_loadu_si512(f.ocr + r);
        __mmask16 inb = _mm512_cmplt_epu32_mask(cr, ncv);   // unresolved FK (-1) -> no join partner
        __m512i sv = _mm512_mask_i32gather_epi32(_mm512_setzero_si512(), inb, cr, f.seg, 1);
        __mmask16 m = _mm512_mask_cmpeq_epi32_mask(inb, _mm512_and_si512(sv, ff), codev);
        _mm512_storeu_si512(list + cnt, _mm512_maskz_compress_epi32(m, _mm512_add_epi32(_mm512_set1_epi32((int)r), iota)));
        cnt += _mm_popcnt_u32(m);
    }
    for (; r < b; r++) {
        uint32_t cr = (uint32_t)f.ocr[r];
        list[cnt] = (int32_t)r;
        cnt += (cr < f.ncust) && f.seg[cr] == f.code;
    }
    // Phase B: per selected order, its lineitem range (<= 8 rows: one masked SIMD step, no branches).
    const __m128i shipv = _mm_set1_epi16(f.ship_gt);
    const __m512i hundred = _mm512_set1_epi64(100);
    int64_t thr = top.n < K ? INT64_MIN : (int64_t)top.c[K - 1].rev;
    for (int64_t i = 0; i < cnt; i++) {
        // software prefetch: CSR offsets 16 orders ahead, lineitem values 4 orders ahead
        if (i + 16 < cnt) _mm_prefetch((const char*)(f.off + list[i + 16]), _MM_HINT_T0);
        if (i + 4 < cnt) {
            const int32_t pb = f.off[list[i + 4]];
            _mm_prefetch((const char*)(f.sd + pb), _MM_HINT_T0);
            _mm_prefetch((const char*)(f.ep + pb), _MM_HINT_T0);
            _mm_prefetch((const char*)(f.dc + pb), _MM_HINT_T0);
        }
        const int32_t rr = list[i];
        const int32_t lb = f.off[rr], n = f.off[rr + 1] - lb;
        int64_t s = 0;
        bool any;
        if ((uint32_t)n <= 8u) {
            __mmask8 k = (__mmask8)((1u << n) - 1);
            __mmask8 m = _mm_mask_cmpgt_epi16_mask(k, _mm_maskz_loadu_epi16(k, f.sd + lb), shipv);
            __m512i ep64 = _mm512_cvtepi32_epi64(_mm256_maskz_loadu_epi32(m, f.ep + lb));
            __m512i dc64 = _mm512_cvtepi8_epi64(_mm_maskz_loadu_epi8(m, f.dc + lb));
            s = _mm512_mask_reduce_add_epi64(m, _mm512_mul_epi32(ep64, _mm512_sub_epi64(hundred, dc64)));
            any = m != 0;
        } else {
            any = false;
            for (int64_t j = lb; j < (int64_t)lb + n; j++)
                if (f.sd[j] > f.ship_gt) { any = true; s += (int64_t)f.ep[j] * (100 - (int64_t)f.dc[j]); }
        }
        if (any & (s >= thr)) {
            top.insert(Cand{(i128)s, (int64_t)f.od[rr], f.okey->get(rr), rr});
            thr = top.n < K ? INT64_MIN : (int64_t)top.c[K - 1].rev;
        }
    }
}
#endif

// Helper threads. Thread 1 is created at the top of main, so its creation overlaps catalog parsing; it waits
// until main publishes the work and the worker count nt, then helpers fan out in a binary tree (node t >= 1
// starts 2t and 2t+1 before working: log-depth start-up). Raw detached pthreads, small stacks, no heap
// allocation in workers (a worker's first malloc creates a glibc arena). Chunks are claimed dynamically, so a
// helper that starts late or fails to spawn only loses parallelism; main waits for the chunk-done counter, never
// joins, and ends the process with _Exit while all shared state is still alive.
struct Pool {
    std::atomic<int> nt{-1};   // -1 = not published yet
    const std::function<void(int)>* work = nullptr;
    pthread_attr_t attr;
};
Pool g_pool;
void* pool_node(void* arg) {
    const int t = (int)(intptr_t)arg;
    int nt;
    while ((nt = g_pool.nt.load(std::memory_order_acquire)) < 0) __builtin_ia32_pause();
    for (int c = 2 * t; c <= 2 * t + 1 && c < nt; c++) {
        pthread_t th;
        pthread_create(&th, &g_pool.attr, pool_node, (void*)(intptr_t)c);
    }
    if (t < nt) (*g_pool.work)(t);
    return nullptr;
}
void pool_start(int nthreads) {
    if (nthreads <= 1) return;
    pthread_attr_init(&g_pool.attr);
    pthread_attr_setstacksize(&g_pool.attr, 256 * 1024);
    pthread_attr_setdetachstate(&g_pool.attr, PTHREAD_CREATE_DETACHED);
    pthread_t th;
    pthread_create(&th, &g_pool.attr, pool_node, (void*)(intptr_t)1);
}
// nt = number of workers including main (thread 0); nt <= 1 releases the waiting helper.
void pool_publish(const std::function<void(int)>* work, int nt) {
    g_pool.work = work;
    g_pool.nt.store(nt, std::memory_order_release);
}

void print_i128(i128 v, std::string& out) {
    // revenue in units of 1/10000 -> exact plain decimal with 4 fractional digits
    bool neg = v < 0;
    unsigned __int128 u = neg ? (unsigned __int128)(-(v + 1)) + 1 : (unsigned __int128)v;
    unsigned __int128 ip = u / 10000;
    unsigned frac = (unsigned)(u % 10000);
    char buf[64];
    int p = 63;
    buf[p] = 0;
    do { buf[--p] = char('0' + (unsigned)(ip % 10)); ip /= 10; } while (ip);
    if (neg) buf[--p] = '-';
    out += &buf[p];
    char f[6] = {'.', char('0' + frac / 1000), char('0' + frac / 100 % 10), char('0' + frac / 10 % 10), char('0' + frac % 10), 0};
    out += f;
}

// Print the result rows and end the process (never returns: helpers may still be running, nothing is destroyed).
[[noreturn]] void emit(const TopK& top, const adb::Column& osp) {
    std::string out;
    for (int i = 0; i < top.n; i++) {
        const Cand& c = top.c[i];
        out += std::to_string(c.key);
        out += '|';
        print_i128(c.rev, out);
        out += '|';
        char dbuf[11];
        adb::format_date((int32_t)c.date, dbuf);
        dbuf[10] = 0;
        out += dbuf;
        out += '|';
        out += std::to_string(osp.get(c.row));
        out += '\n';
    }
    std::fwrite(out.data(), 1, out.size(), stdout);
    std::fflush(stdout);
    TIMEPOINT("output");
    std::_Exit(0);   // no unmapping, no thread teardown, no destructors
}

int64_t abs_max(const adb::Column& c) { return std::max(c.max < 0 ? -c.max : c.max, c.min < 0 ? -c.min : c.min); }

}  // namespace

int main(int argc, char** argv) {
    if (argc < 3) { std::fprintf(stderr, "usage: %s <store_dir> <num_threads>\n", argv[0]); return 2; }
    int nthreads = std::max(1, std::atoi(argv[2]));
    pool_start(nthreads);
    // load only the column files this query reads (l_orderkey_row only on the no-CSR fallback path)
    adb::Store st(argv[1], {"customer/c_mktsegment", "orders/o_orderdate", "orders/o_custkey_row", "orders/o_orderkey",
                            "orders/o_shippriority", "orders/li_offsets", "lineitem/l_shipdate", "lineitem/l_extendedprice",
                            "lineitem/l_discount"});
    TIMEPOINT("store");
    const adb::Table& C = st.table("customer");
    const adb::Table& O = st.table("orders");
    const adb::Table& L = st.table("lineitem");

    // ---- facts the join strategy depends on ----
    if (!O.fact_true("pk_unique")) violated("orders.o_orderkey not verified unique (fact pk_unique)");
    if (!C.fact_true("pk_unique")) violated("customer.c_custkey not verified unique (fact pk_unique)");

    const adb::Column& seg = C.col("c_mktsegment");
    const adb::Column& od = O.col("o_orderdate");
    const adb::Column& ocr = O.col("o_custkey_row");
    const adb::Column& okey = O.col("o_orderkey");
    const adb::Column& osp = O.col("o_shippriority");
    const adb::Column& sd = L.col("l_shipdate");
    const adb::Column& ep = L.col("l_extendedprice");
    const adb::Column& dc = L.col("l_discount");

    if (ocr.enc != adb::Enc::Int || ocr.width != 4) violated("o_custkey_row is not int32");

    // c_mktsegment = 'BUILDING' -> code (or string compare on a non-dict column)
    int64_t seg_code = -1;
    std::vector<uint8_t> seg_ok;   // only for non-dict encodings
    if (seg.enc == adb::Enc::Dict) {
        seg_code = seg.dict_find("BUILDING");
    } else {
        seg_ok.resize((size_t)C.rows);
        for (int64_t i = 0; i < C.rows; i++) seg_ok[i] = seg.str(i) == "BUILDING";
        seg_code = 1;
    }

    TopK top;
    if (seg_code < 0) pool_publish(nullptr, 1);   // 'BUILDING' absent: empty result
    else {
        Ctx x;
        x.dhi = DATE_X;           // o_orderdate < X
        x.ship_gt = DATE_X;       // l_shipdate > X
        x.dlo = INT64_MIN;
        x.seg_code = seg_code;
        x.ncust = (uint64_t)C.rows;
        x.okey = &okey;
        // spread fact: l_shipdate - o_orderdate <= hi for every lineitem  =>  o_orderdate >= X + 1 - hi
        if (L.has_fact("spread.l_shipdate-o_orderdate") && !T_NOSPREAD) {
            std::string s = L.fact("spread.l_shipdate-o_orderdate");
            auto comma = s.find(',');
            if (comma != std::string::npos) {
                int64_t hi = std::strtoll(s.c_str() + comma + 1, nullptr, 10);
                x.dlo = (int64_t)DATE_X + 1 - hi;
            }
        }

        const bool csr_ok = !T_NOCSR && O.fact_true("li_offsets") && O.has("li_offsets") && O.col("li_offsets").width == 4 &&
                            O.col("li_offsets").n == O.rows + 1;
        if (csr_ok) {
            const adb::Column& lo = O.col("li_offsets");
            x.li_off = lo.data<int32_t>();
            if (O.rows > 0 && ((int64_t)x.li_off[0] != 0 || (int64_t)x.li_off[O.rows] != L.rows)) violated("li_offsets does not cover lineitem");
            // orders row range: o_orderdate sorted => binary search, else all rows (kernel re-checks the predicate)
            int64_t rlo = 0, rhi = O.rows;
            const bool od_sorted = od.sorted && !T_UNSORTED;
            if (od_sorted && od.enc == adb::Enc::Int) {
                auto lb = [&](int64_t v) { int64_t a = 0, b = O.rows; while (a < b) { int64_t m = (a + b) / 2; if (od.get(m) < v) a = m + 1; else b = m; } return a; };
                rlo = x.dlo == INT64_MIN ? 0 : lb(x.dlo);
                rhi = lb(x.dhi);
            }
            // int64 accumulation is exact if |ep|*|100-disc|*lineitem.rows < 2^63
            const i128 bound = (i128)abs_max(ep) * (i128)std::max(100 - dc.min, dc.max - 100) * (i128)std::max<int64_t>(L.rows, 1);
            const bool small = bound < ((i128)1 << 62);
            const bool fast = !T_GENERIC && small && od.enc == adb::Enc::Int && od.width == 2 && sd.enc == adb::Enc::Int && sd.width == 2 &&
                              ep.enc == adb::Enc::Int && ep.width == 4 && dc.enc == adb::Enc::Int && dc.width == 1 &&
                              seg.enc == adb::Enc::Dict && seg.width == 1;

            bool use_avx = false;
            std::vector<uint8_t> seg_pad;   // padded copy of the codes if the 3-byte gather overrun would leave the mapping
#ifdef HAVE_AVX512
            FastIn fin{};
            if (fast && od_sorted && !T_NOAVX && C.rows < (int64_t)INT32_MAX && O.rows < (int64_t)INT32_MAX && DATE_X < INT16_MAX) {
                use_avx = true;
                const uint8_t* sp = seg.data<uint8_t>();
                if (C.rows > 0 && (((uintptr_t)(sp + C.rows - 1)) & 4095) > 4092) {
                    seg_pad.assign(sp, sp + C.rows);
                    seg_pad.resize((size_t)C.rows + 4, 0);
                    sp = seg_pad.data();
                }
                fin = FastIn{ocr.data<int32_t>(), sp, od.data<int16_t>(), sd.data<int16_t>(), ep.data<int32_t>(),
                             dc.data<int8_t>(), x.li_off, (uint32_t)C.rows, (int32_t)seg_code, (int16_t)DATE_X, &okey};
            }
#endif
            const int64_t nrows = std::max<int64_t>(rhi - rlo, 0);
            const int64_t CHUNK = 2048;
            const int64_t nchunks = (nrows + CHUNK - 1) / CHUNK;
            // The work is small (~0.2 ms per 100K orders rows on one thread, memory-latency bound) and a thread
            // start costs 20-50 us here, so use one worker per ROWS_PER_THREAD rows of the date range (tuned on
            // SF1/SF3: 2 workers at SF1, 6 at SF3, ~22 at SF10), never more than requested.
#ifndef ROWS_PER_THREAD
#define ROWS_PER_THREAD 32768
#endif
            int nt = (int)std::min<int64_t>(nthreads, std::max<int64_t>(1, nrows / ROWS_PER_THREAD));
            // all per-thread memory is allocated here: a worker that calls malloc gets a new glibc arena (slow)
            std::vector<TopK> tops((size_t)nt);
            std::vector<int32_t> lists(use_avx ? (size_t)nt * (CHUNK + 16) : 0);
            std::atomic<int64_t> next{0}, done{0};
            std::function<void(int)> work = [&](int t) {
                TopK& tk = tops[(size_t)t];
                int32_t* list = use_avx ? lists.data() + (size_t)t * (CHUNK + 16) : nullptr;
                for (;;) {
                    int64_t c = next.fetch_add(1, std::memory_order_relaxed);
                    if (c >= nchunks) break;
                    int64_t a = rlo + c * CHUNK, b = std::min(rhi, a + CHUNK);
#ifdef HAVE_AVX512
                    if (use_avx) { kernel_fast(fin, a, b, tk, list); done.fetch_add(1, std::memory_order_release); continue; }
#endif
                    if (fast)
                        kernel<int64_t>(x, a, b, Arr<int16_t>{od.data<int16_t>()}, Arr<int32_t>{ocr.data<int32_t>()},
                                        Arr<uint8_t>{seg.data<uint8_t>()}, Arr<int16_t>{sd.data<int16_t>()},
                                        Arr<int32_t>{ep.data<int32_t>()}, Arr<int8_t>{dc.data<int8_t>()}, tk);
                    else if (seg.enc == adb::Enc::Dict)
                        kernel<i128>(x, a, b, Gen{&od}, Arr<int32_t>{ocr.data<int32_t>()}, Gen{&seg}, Gen{&sd}, Gen{&ep}, Gen{&dc}, tk);
                    else
                        kernel<i128>(x, a, b, Gen{&od}, Arr<int32_t>{ocr.data<int32_t>()}, Arr<uint8_t>{seg_ok.data()}, Gen{&sd}, Gen{&ep}, Gen{&dc}, tk);
                    done.fetch_add(1, std::memory_order_release);   // publishes tk's updates for this chunk
                }
            };
            pool_publish(&work, nt);
            work(0);
            while (done.load(std::memory_order_acquire) < nchunks) __builtin_ia32_pause();
            TIMEPOINT("kernel");
            for (auto& tk : tops)
                for (int i = 0; i < tk.n; i++) top.insert(tk.c[i]);
            emit(top, osp);   // inside this scope: work/tops/next stay alive for late helpers
        } else {
            // General path (no CSR): scan lineitem, resolve each row's order through l_orderkey_row, aggregate per
            // orders row. Single-threaded; only reachable on stores whose lineitems are not all attached to orders.
            pool_publish(nullptr, 1);   // single-threaded path: release the waiting helper
            adb::Store st2(argv[1], std::vector<std::string>{"lineitem/l_orderkey_row"});
            const adb::Column& lor = st2.table("lineitem").col("l_orderkey_row");
            if (lor.enc != adb::Enc::Int || lor.width != 4) violated("l_orderkey_row is not int32");
            const int32_t* lr = lor.data<int32_t>();
            std::vector<i128> sum((size_t)O.rows, 0);
            std::vector<uint8_t> hit((size_t)O.rows, 0);
            const int32_t* ocrp = ocr.data<int32_t>();
            for (int64_t j = 0; j < L.rows; j++) {
                if (sd.get(j) <= x.ship_gt) continue;
                int64_t r = lr[j];
                if ((uint64_t)r >= (uint64_t)O.rows) continue;
                int64_t d = od.get(r);
                if (d >= x.dhi) continue;
                int64_t cr = ocrp[r];
                if ((uint64_t)cr >= x.ncust) continue;
                if ((seg.enc == adb::Enc::Dict ? seg.get(cr) : (int64_t)seg_ok[cr]) != seg_code) continue;
                sum[r] += (i128)ep.get(j) * (i128)(100 - dc.get(j));
                hit[r] = 1;
            }
            for (int64_t r = 0; r < O.rows; r++)
                if (hit[r]) top.insert(Cand{sum[r], od.get(r), okey.get(r), r});
        }
    }

    emit(top, osp);
}

