// TPC-H Q3 template over an AgentDB store.  ./query <store> <threads> <segment> <orderdate<> <shipdate>>
#include <algorithm>
#include <atomic>
#include <climits>
#include <new>
#include <pthread.h>
#include <sched.h>
#include <immintrin.h>
#if defined(__AVX512F__) && defined(__AVX512VL__) && defined(__AVX512BW__) && defined(__AVX512DQ__) && defined(__BMI2__)
#define HAVE_512 1
#endif
#include "reader.h"

typedef __int128 i128;
using rd::Col;
using rd::sv;

[[noreturn]] static void violated(const char* what) {
    std::fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    _exit(3);
}

// ---------------------------------------------------------------- dates (days since 1970-01-01)
static int32_t days_from_civil(int y, unsigned m, unsigned d) {
    y -= m <= 2;
    const int era = (y >= 0 ? y : y - 399) / 400;
    const unsigned yoe = (unsigned)(y - era * 400);
    const unsigned doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
    const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    return era * 146097 + (int)doe - 719468;
}
static void format_date(int32_t z, char* o) {
    z += 719468;
    const int era = (z >= 0 ? z : z - 146096) / 146097;
    const unsigned doe = (unsigned)(z - era * 146097);
    const unsigned yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    const unsigned doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    const unsigned mp = (5 * doy + 2) / 153, d = doy - (153 * mp + 2) / 5 + 1, m = mp + (mp < 10 ? 3 : -9);
    const int y = (int)yoe + era * 400 + (m <= 2);
    const char t[10] = {char('0' + y / 1000 % 10), char('0' + y / 100 % 10), char('0' + y / 10 % 10), char('0' + y % 10), '-',
                        char('0' + m / 10), char('0' + m % 10), '-', char('0' + d / 10), char('0' + d % 10)};
    std::memcpy(o, t, 10);
}
static int32_t parse_date(const char* s) {
    bool ok = std::strlen(s) == 10 && s[4] == '-' && s[7] == '-';
    for (int i = 0; ok && i < 10; i++)
        if (i != 4 && i != 7 && (s[i] < '0' || s[i] > '9')) ok = false;
    if (ok) {
        auto two = [&](int i) { return (unsigned)((s[i] - '0') * 10 + (s[i + 1] - '0')); };
        int32_t d = days_from_civil((int)(two(0) * 100 + two(2)), two(5), two(8));
        char b[10];
        format_date(d, b);
        if (std::memcmp(b, s, 10) == 0) return d;
    }
    std::fprintf(stderr, "bad date parameter: %s\n", s);
    _exit(2);
}

// ---------------------------------------------------------------- columns
static Col c_seg("customer", "c_mktsegment"), c_cust("orders", "o_custkey_row"), c_od("orders", "o_orderdate"),
    c_ok("orders", "o_orderkey"), c_sp("orders", "o_shippriority"), c_off("orders", "li_offsets"),
    c_sh("lineitem", "l_shipdate"), c_ep("lineitem", "l_extendedprice"), c_di("lineitem", "l_discount"),
    c_lo("lineitem", "l_orderkey_row");

// ---------------------------------------------------------------- top-10 (o_orderdate/o_orderkey are read with pread)
template <class A> struct Cand { A rev; int64_t row; };
template <class A> static bool better(const Cand<A>& a, const Cand<A>& b) {
    if (a.rev != b.rev) return a.rev > b.rev;
    int64_t x = c_od.pget(a.row), y = c_od.pget(b.row);
    if (x != y) return x < y;
    return c_ok.pget(a.row) < c_ok.pget(b.row);
}
template <class A> struct Top {
    Cand<A> c[10];  // best first
    int n = 0;
    void add(const Cand<A>& x) {
        if (n == 10) { if (!better(x, c[9])) return; }
        else n++;
        int i = n - 1;
        while (i > 0 && better(x, c[i - 1])) { c[i] = c[i - 1]; i--; }
        c[i] = x;
    }
};

static char* put_int(char* o, i128 v) {
    if (v < 0) { *o++ = '-'; v = -v; }
    char b[48]; int k = 48;
    do { b[--k] = char('0' + (int)(v % 10)); v /= 10; } while (v);
    std::memcpy(o, b + k, (size_t)(48 - k));
    return o + (48 - k);
}
[[noreturn]] static void finish() { _exit(0); }
template <class A> [[noreturn]] static void print(const Top<A>& t) {
    char buf[10 * 192], *o = buf;
    for (int i = 0; i < t.n; i++) {
        int64_t r = t.c[i].row;
        o = put_int(o, c_ok.pget(r));
        *o++ = '|';
        i128 v = t.c[i].rev;
        if (v < 0) { *o++ = '-'; v = -v; }
        o = put_int(o, v / 10000);
        int f = (int)(v % 10000);
        *o++ = '.';
        for (int d = 1000; d; d /= 10) *o++ = char('0' + f / d % 10);
        *o++ = '|';
        format_date((int32_t)c_od.pget(r), o);
        o += 10;
        *o++ = '|';
        o = put_int(o, c_sp.pget(r));
        *o++ = '\n';
    }
    for (const char* p = buf; p < o;) {
        ssize_t k = write(1, p, (size_t)(o - p));
        if (k <= 0) _exit(4);
        p += k;
    }
    finish();
}

// ---------------------------------------------------------------- fast path
static const int MAXT = 256;          // upper bound on the threads this program uses
static const int64_t CH = 1024;       // orders per vectorised step
static const int64_t BM = 32768;      // customers per bitmap morsel (a multiple of 64)

static struct {
    const int32_t* cust; const int32_t* off;
    const int16_t* ship; const int32_t* ep; const int8_t* disc;
    const uint8_t* seg; uint8_t code;
    uint32_t* bits;                   // segment bitmap over customer rows (nullptr: test seg[] directly)
    int64_t ncust, nbm;
    int16_t d3;
    int64_t ub;                       // >= max(0, ep*(100-disc)) of every lineitem
    int64_t fmax;                     // > 0: revenue(order) <= fmax * sum(ep of its lineitems); 0: no such bound
    int64_t begin, split, end;        // orders [begin,split): test l_shipdate; [split,end): all lineitems qualify
    int64_t morsel, m0, nm;           // morsel i = orders [(m0+i)*morsel, (m0+i+1)*morsel) clipped to [begin,end)
    int nt;
} q;
alignas(64) static std::atomic<int64_t> bm_next{0};
alignas(64) static std::atomic<int64_t> bm_done{0};
alignas(64) static std::atomic<int64_t> m_next{0};
alignas(64) static std::atomic<int64_t> m_done{0};
alignas(64) static std::atomic<int64_t> g_thr{INT64_MIN};  // revenue of the 10th best group so far
alignas(64) static std::atomic<int> g_lock{0};
static Top<int64_t> g_top;

struct Spin {  // busy wait, yielding the CPU now and then (the machine may be oversubscribed)
    int k = 0;
    void operator()() { if (++k < 2000) _mm_pause(); else { sched_yield(); k = 1900; } }
};

static __attribute__((noinline)) void submit(int64_t v, int64_t r) {
    Spin s;
    while (g_lock.load(std::memory_order_relaxed) || g_lock.exchange(1, std::memory_order_acquire)) s();
    g_top.add({v, r});
    if (g_top.n == 10) g_thr.store(g_top.c[9].rev, std::memory_order_relaxed);
    g_lock.store(0, std::memory_order_release);
}

// Revenue of the qualifying lineitems in [j,e); *hit nonzero iff there is one (the group exists).
static inline int64_t revenue(bool check, int64_t j, int64_t e, unsigned* hit) {
    unsigned h = 0;
#ifdef HAVE_512
    __m512i sum = _mm512_setzero_si512();
    const __m512i c100 = _mm512_set1_epi64(100);
    for (; j < e; j += 8) {
        __mmask8 m = (__mmask8)_bzhi_u32(0xff, (unsigned)std::min<int64_t>(e - j, 8));
        if (check) m = _mm_mask_cmpgt_epi16_mask(m, _mm_maskz_loadu_epi16(m, q.ship + j), _mm_set1_epi16(q.d3));
        h |= m;
        __m512i p = _mm512_cvtepi32_epi64(_mm256_maskz_loadu_epi32(m, q.ep + j));
        __m512i d = _mm512_cvtepi8_epi64(_mm_maskz_loadu_epi8(m, q.disc + j));
        // ep is int32 and 100-disc fits int32: the signed 32x32->64 multiply is exact
        sum = _mm512_mask_add_epi64(sum, m, sum, _mm512_mul_epi32(p, _mm512_sub_epi64(c100, d)));
    }
    *hit = h;
    return _mm512_reduce_add_epi64(sum);
#else
    int64_t s = 0;
    for (; j < e; j++)
        if (!check || q.ship[j] > q.d3) { s += (int64_t)q.ep[j] * (100 - q.disc[j]); h = 1; }
    *hit = h;
    return s;
#endif
}
static inline int64_t sum_price(int64_t j, int64_t e) {
#ifdef HAVE_512
    __m512i s = _mm512_cvtepi32_epi64(_mm256_maskz_loadu_epi32((__mmask8)_bzhi_u32(0xff, (unsigned)std::min<int64_t>(e - j, 8)), q.ep + j));
    for (j += 8; __builtin_expect(j < e, 0); j += 8)
        s = _mm512_add_epi64(s, _mm512_cvtepi32_epi64(_mm256_maskz_loadu_epi32((__mmask8)_bzhi_u32(0xff, (unsigned)std::min<int64_t>(e - j, 8)), q.ep + j)));
    return _mm512_reduce_add_epi64(s);
#else
    int64_t s = 0;
    for (; j < e; j++) s += q.ep[j];
    return s;
#endif
}

// Orders [a,b): lineitem count -> segment -> price-sum bound -> exact revenue -> shared top 10.
template <bool BITS> static void scan(bool check, int64_t a, int64_t b) {
    int32_t rs[CH + 16], cs[CH + 16];
    for (; a < b; a += CH) {
        const int64_t e = std::min(b, a + CH);
        const int64_t t = g_thr.load(std::memory_order_relaxed);
        // cnt lineitems give revenue <= cnt*ub, and <= fmax*sum(ep): below t the order cannot be in the top 10.
        int64_t minc = 1, mins = INT64_MIN;
        if (t > 0 && q.ub > 0) minc = std::max<int64_t>(1, (t - 1) / q.ub + 1);
        if (t > 0 && q.fmax > 0) mins = (t - 1) / q.fmax + 1;
        const int32_t mc = (int32_t)std::min<int64_t>(minc, INT32_MAX);
        int k = 0;
#ifdef HAVE_512
        const __m512i vmc = _mm512_set1_epi32(mc), step = _mm512_set1_epi32(16);
        __m512i id = _mm512_add_epi32(_mm512_set1_epi32((int32_t)a),
                                      _mm512_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15));
        for (int64_t r = a; r < e; r += 16) {
            __mmask16 m = (__mmask16)_bzhi_u32(0xffff, (unsigned)std::min<int64_t>(e - r, 16));
            __m512i cnt = _mm512_sub_epi32(_mm512_maskz_loadu_epi32(m, q.off + r + 1), _mm512_maskz_loadu_epi32(m, q.off + r));
            __m512i cu = _mm512_maskz_loadu_epi32(m, q.cust + r);
            m = _mm512_mask_cmpge_epi32_mask(m, cnt, vmc);
            _mm512_storeu_si512(rs + k, _mm512_maskz_compress_epi32(m, id));
            _mm512_storeu_si512(cs + k, _mm512_maskz_compress_epi32(m, cu));
            k += __builtin_popcount(m);
            id = _mm512_add_epi32(id, step);
        }
#else
        for (int64_t r = a; r < e; r++) {
            rs[k] = (int32_t)r;
            cs[k] = q.cust[r];
            k += q.off[r + 1] - q.off[r] >= mc;
        }
#endif
        int n = 0;
        for (int i = 0; i < k; i++) {
            uint32_t c = (uint32_t)cs[i];
            rs[n] = rs[i];
            if (BITS) n += (int)(q.bits[c >> 5] >> (c & 31) & 1);
            else n += q.seg[c] == q.code;
        }
        for (int i = 0; i < n; i++) {
            const int64_t r = rs[i], j = q.off[r], je = q.off[r + 1];
            if (sum_price(j, je) < mins) continue;
            unsigned hit;
            int64_t v = revenue(check, j, je, &hit);
            if (hit && v >= g_thr.load(std::memory_order_relaxed)) submit(v, r);
        }
    }
}

static void build_bits(int64_t a, int64_t b) {  // a is a multiple of 64
    int64_t i = a;
#ifdef HAVE_512
    const __m512i code = _mm512_set1_epi8((char)q.code);
    for (; i < b; i += 64) {
        __mmask64 m = _bzhi_u64(~0ull, (unsigned)std::min<int64_t>(b - i, 64));
        uint64_t w = _mm512_mask_cmpeq_epi8_mask(m, _mm512_maskz_loadu_epi8(m, q.seg + i), code);
        std::memcpy(q.bits + i / 32, &w, 8);
    }
#else
    for (; i < b; i++) q.bits[i >> 5] |= (uint32_t)(q.seg[i] == q.code) << (i & 31);
#endif
}

static void work() {
    if (q.bits) {
        for (int64_t i; (i = bm_next.fetch_add(1, std::memory_order_relaxed)) < q.nbm;) {
            build_bits(i * BM, std::min(q.ncust, (i + 1) * BM));
            bm_done.fetch_add(1, std::memory_order_release);
        }
        for (Spin s; bm_done.load(std::memory_order_acquire) < q.nbm;) s();
    }
    for (int64_t i; (i = m_next.fetch_add(1, std::memory_order_relaxed)) < q.nm;) {
        int64_t a = std::max(q.begin, (q.m0 + i) * q.morsel), b = std::min(q.end, (q.m0 + i + 1) * q.morsel);
        int64_t s = std::max(a, std::min(b, q.split));
        if (q.bits) { scan<true>(true, a, s); scan<true>(false, s, b); }
        else { scan<false>(true, a, s); scan<false>(false, s, b); }
        m_done.fetch_add(1, std::memory_order_release);
    }
}

// Thread i starts threads 2i+1 and 2i+2 (below q.nt) and then works. Nobody is joined: the main thread waits until
// every morsel is done; a thread that starts later finds no morsel and dies in _exit.
static const size_t STACK = 128 << 10;
static char* g_stacks;
static void spawn_children(int id);
static void* thread_main(void* arg) {
    spawn_children((int)(intptr_t)arg);
    work();
    for (;;) pause();  // never return: thread exit would only add work before _exit
    return nullptr;
}
static void spawn_children(int id) {
    for (int c = 2 * id + 1; c <= 2 * id + 2 && c < q.nt; c++) {
        if (m_next.load(std::memory_order_relaxed) >= q.nm) return;
        pthread_attr_t at;
        pthread_t th;
        if (pthread_attr_init(&at) != 0 || pthread_attr_setstack(&at, g_stacks + (size_t)c * STACK, STACK) != 0) return;
        if (pthread_create(&th, &at, thread_main, (void*)(intptr_t)c) != 0) return;  // fewer threads, same result
    }
}

int main(int argc, char** argv) {
    if (argc != 6) {
        std::fprintf(stderr, "usage: %s <store_dir> <num_threads> <segment> <orderdate bound> <shipdate bound>\n", argv[0]);
        return 2;
    }
    const int T = std::min(MAXT, std::max(1, std::atoi(argv[2])));
    const sv segment = argv[3];
    const int32_t D2 = parse_date(argv[4]), D3 = parse_date(argv[5]);

    rd::Rows C{"customer"}, O{"orders"}, L{"lineitem"};
    rd::Fact f_pk{"orders", "pk_unique"}, f_fk1{"orders", "fk_valid.o_custkey"}, f_fk2{"lineitem", "fk_valid.l_orderkey"},
        f_off{"orders", "li_offsets"}, f_cl{"lineitem", "clustered_by_order"}, f_spread{"lineitem", "spread.l_shipdate-o_orderdate"};
    rd::Rows* rows[] = {&C, &O, &L};
    Col* cols[] = {&c_seg, &c_cust, &c_od, &c_ok, &c_sp, &c_off, &c_sh, &c_ep, &c_di, &c_lo};
    rd::Fact* facts[] = {&f_pk, &f_fk1, &f_fk2, &f_off, &f_cl, &f_spread};
    rd::open_store(argv[1], rows, 3, cols, 10, facts, 6);

    if (C.rows == 0 || O.rows == 0 || L.rows == 0) finish();
    // Guaranteed by DATA.md, verified by the loader; nothing below is right without them.
    if (!f_pk.is("1")) violated("orders.pk_unique (group = order)");
    if (!f_fk1.is("1")) violated("orders.fk_valid.o_custkey");
    if (!f_fk2.is("1")) violated("lineitem.fk_valid.l_orderkey");
    for (Col* c : cols) {
        if (c == &c_off) continue;  // optional, checked below
        if (!c->has) rd::die("missing column", c->table, c->name);
        if (c->n != (c->table == "customer" ? C.rows : c->table == "orders" ? O.rows : L.rows)) rd::die("row count mismatch", c->table, c->name);
        if (c != &c_seg && c->enc != rd::Int) rd::die("unexpected encoding", c->table, c->name);
    }
    if (c_cust.width != 4 || c_lo.width != 4) rd::die("rowid columns must be int32");

    const bool mm = c_od.has_minmax && c_sh.has_minmax && c_ep.has_minmax && c_di.has_minmax;
    if (mm && (D2 <= c_od.min || D3 >= c_sh.max)) finish();  // nothing qualifies (exact column min/max)
    int64_t dc = 0;
    if (c_seg.enc == rd::Dict) {
        c_seg.open_dict();
        if ((dc = c_seg.dict_find(segment)) < 0) finish();
    }
    c_od.open();
    c_ok.open();
    c_sp.open();

    // Fast-path conditions, all from this store's catalog.
    i128 hi_line = 0, abs_line = 0;  // corners of the (price, discount) box bound ep*(100-disc)
    for (int64_t p : {c_ep.min, c_ep.max})
        for (int64_t d : {c_di.min, c_di.max}) {
            i128 v = (i128)p * (100 - (i128)d);
            hi_line = std::max(hi_line, v);
            abs_line = std::max(abs_line, v < 0 ? -v : v);
        }
    const bool fast = mm && f_off.is("1") && f_cl.is("1") && c_off.has && c_off.enc == rd::Int && c_off.width == 4 &&
                      c_off.n == O.rows + 1 && c_od.sorted && c_sh.width == 2 && c_ep.width == 4 && c_di.width == 1 &&
                      c_sh.min > INT16_MIN && O.rows < INT32_MAX - 64 &&
                      abs_line <= (i128)INT64_MAX / L.rows;  // no int64 overflow in any sum

    // Range of qualifying orders: [begin, split) must test l_shipdate, in [split, end) every lineitem ships after D3.
    int64_t begin = 0, split = 0, end = 0;
    if (fast) {
        auto lower = [&](int64_t v, int64_t a, int64_t b) {  // first row in [a,b) with o_orderdate >= v, else b
            const int64_t N = 1024;
            alignas(8) char buf[N * 8];
            while (b - a > N) { int64_t m = (a + b) / 2; if (c_od.pget(m) < v) a = m + 1; else b = m; }
            c_od.pread_raw(a, b - a, buf);
            int64_t k = 0, n = b - a;
            while (k < n && c_od.load(buf + k * c_od.width) < v) k++;
            return a + k;
        };
        split = end = D2 > c_od.max ? O.rows : lower(D2, 0, O.rows);
        long long slo, shi;
        char sb[64];
        if (f_spread.value.size() < sizeof sb) {
            std::memcpy(sb, f_spread.value.data(), f_spread.value.size());
            sb[f_spread.value.size()] = 0;
            char *x, *y;
            slo = std::strtoll(sb, &x, 10);
            if (x != sb && *x == ',') {
                shi = std::strtoll(x + 1, &y, 10);
                if (y != x + 1 && *y == 0) {
                    const int64_t vb = (int64_t)D3 + 1 - shi, vs = (int64_t)D3 + 1 - slo;
                    begin = vb <= c_od.min ? 0 : lower(vb, 0, end);
                    split = vs <= c_od.min ? begin : lower(vs, begin, end);
                }
            }
        }
        if (begin >= end) finish();
    }

    c_seg.map();
    const uint8_t* segp;
    uint8_t code = 1;
    if (c_seg.enc == rd::Dict && c_seg.width == 1) {
        segp = c_seg.data<uint8_t>();
        code = (uint8_t)dc;
    } else {  // any other encoding: one flag byte per customer
        uint8_t* flag = (uint8_t*)std::malloc((size_t)C.rows);
        if (!flag) rd::die("out of memory");
        for (int64_t i = 0; i < C.rows; i++) flag[i] = c_seg.enc == rd::Dict ? c_seg.get(i) == dc : c_seg.str(i) == segment;
        segp = flag;
    }
    c_cust.map();
    c_sh.map();
    c_ep.map();
    c_di.map();
    const int32_t* cust = c_cust.data<int32_t>();

    if (!fast) {  // general path: any widths, any row order, 128-bit sums
        c_od.map();
        c_lo.map();
        const int32_t* lo = c_lo.data<int32_t>();
        uint8_t* f = (uint8_t*)std::calloc((size_t)O.rows, 1);  // 1 = order qualifies, 2 = has a qualifying lineitem
        i128* rev = (i128*)std::calloc((size_t)O.rows, sizeof(i128));
        if (!f || !rev) rd::die("out of memory");
        for (int64_t r = 0; r < O.rows; r++) f[r] = c_od.get(r) < D2 && segp[cust[r]] == code;
        for (int64_t i = 0; i < L.rows; i++) {
            int32_t r = lo[i];
            if (f[r] && c_sh.get(i) > D3) { rev[r] += (i128)c_ep.get(i) * (100 - c_di.get(i)); f[r] |= 2; }
        }
        Top<i128> top;
        for (int64_t r = 0; r < O.rows; r++)
            if (f[r] & 2) top.add({rev[r], r});
        print(top);
    }

    c_off.open();
    if (c_off.pget(0) != 0 || c_off.pget(O.rows) != L.rows) violated("li_offsets covers lineitem");
    c_off.map();
    q.cust = cust;
    q.off = c_off.data<int32_t>();
    q.ship = c_sh.data<int16_t>();
    q.ep = c_ep.data<int32_t>();
    q.disc = c_di.data<int8_t>();
    q.seg = segp;
    q.code = code;
    q.d3 = (int16_t)std::max<int64_t>(D3, c_sh.min - 1);  // D3 < sh.max <= INT16_MAX was checked above
    q.ub = (int64_t)hi_line;
    q.fmax = c_ep.min >= 0 && c_di.min < 100 ? 100 - c_di.min : 0;
    q.begin = begin; q.split = split; q.end = end;
    const int64_t n = end - begin;
    // Tuning only (any values give the same answer). Morsels are aligned to 16384 orders = 64 KB of the int32 order
    // columns, the kernel's fault-around window. Below ~40K orders starting a thread costs more than it saves; beyond
    // about 20 threads the scan is limited by memory bandwidth and page-fault contention.
    q.morsel = 16384;
    q.nt = n < 40000 ? 1 : (int)std::min<int64_t>({T, (n + q.morsel - 1) / q.morsel, 6 + n / 400000, 20});
    q.m0 = begin / q.morsel;
    q.nm = (end - 1) / q.morsel - q.m0 + 1;
    if (q.nt > 1) {
        void* p = mmap(nullptr, (size_t)q.nt * STACK, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
        if (p == MAP_FAILED) q.nt = 1;
        g_stacks = (char*)p;
    }
    q.ncust = C.rows;
    const bool bits = n >= C.rows / 4;
    if (bits) {
        q.nbm = (C.rows + BM - 1) / BM;
        q.bits = (uint32_t*)std::calloc((size_t)(C.rows / 64 + 1), 8);
        if (!q.bits) rd::die("out of memory");
    }
    spawn_children(0);
    work();
    for (Spin s; m_done.load(std::memory_order_acquire) < q.nm;) s();
    // No thread can still hold g_lock: submit() only happens inside a morsel.
    print(g_top);
}
