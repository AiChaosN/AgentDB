// TPC-H Q3 template over an AgentDB store.  ./query <store> <threads> <segment> <orderdate<> <shipdate>>
#include <algorithm>
#include <atomic>
#include <climits>
#include <string>
#include <thread>
#include <vector>
#if defined(__AVX512F__) && defined(__AVX512VL__) && defined(__AVX512BW__) && defined(__AVX512DQ__)
#include <immintrin.h>
#define HAVE_512 1
#endif
#include "store_lean.h"

typedef __int128 i128;
using adb::Column;
using adb::Table;

[[noreturn]] static void violated(const char* what) {
    std::fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    _exit(3);
}

static int32_t parse_date(const char* s) {
    bool ok = std::strlen(s) == 10 && s[4] == '-' && s[7] == '-';
    for (int i = 0; ok && i < 10; i++)
        if (i != 4 && i != 7 && (s[i] < '0' || s[i] > '9')) ok = false;
    if (ok) {
        int32_t d = adb::date(s);
        char b[10];
        adb::format_date(d, b);
        if (std::memcmp(b, s, 10) == 0) return d;
    }
    std::fprintf(stderr, "bad date parameter: %s\n", s);
    _exit(2);
}

// ---------------------------------------------------------------- top-10
static const Column *g_od, *g_ok;  // o_orderdate, o_orderkey (tie-breaks and output)

template <class A> struct Cand { A rev; int64_t row; };
template <class A> static bool better(const Cand<A>& a, const Cand<A>& b) {
    if (a.rev != b.rev) return a.rev > b.rev;
    int64_t x = g_od->get(a.row), y = g_od->get(b.row);
    if (x != y) return x < y;
    return g_ok->get(a.row) < g_ok->get(b.row);
}
template <class A> struct Top {
    Cand<A> c[10];  // best first
    int n = 0;
    bool add(const Cand<A>& x) {  // true iff inserted
        if (n == 10) { if (!better(x, c[9])) return false; }
        else n++;
        int i = n - 1;
        while (i > 0 && better(x, c[i - 1])) { c[i] = c[i - 1]; i--; }
        c[i] = x;
        return true;
    }
};

static void put_int(std::string& o, i128 v) {
    if (v < 0) { o += '-'; v = -v; }
    char b[48]; int k = 48;
    do { b[--k] = char('0' + (int)(v % 10)); v /= 10; } while (v);
    o.append(b + k, 48 - k);
}
template <class A> static void print(const Top<A>& t, const Column& sp) {
    std::string o;
    for (int i = 0; i < t.n; i++) {
        int64_t r = t.c[i].row;
        put_int(o, g_ok->get(r));
        o += '|';
        i128 v = t.c[i].rev;
        if (v < 0) { o += '-'; v = -v; }
        put_int(o, v / 10000);
        char f[8];
        std::snprintf(f, sizeof f, ".%04d", (int)(v % 10000));
        o += f;
        o += '|';
        char d[10];
        adb::format_date((int32_t)g_od->get(r), d);
        o.append(d, 10);
        o += '|';
        put_int(o, sp.get(r));
        o += '\n';
    }
    if (std::fwrite(o.data(), 1, o.size(), stdout) != o.size() || std::fflush(stdout) != 0) _exit(4);
}
[[noreturn]] static void finish() { std::fflush(stdout); _exit(0); }  // skip munmap/destructors

// ---------------------------------------------------------------- fast path
struct Q {
    const int32_t* cust; const int32_t* off;
    const int16_t* ship; const int32_t* ep; const int8_t* disc;
    const uint8_t* seg; uint8_t code;
    int16_t d3;
    int64_t ub;  // >= ep*(100-disc) of every lineitem, >= 0
    std::atomic<int64_t> thr{INT64_MIN};  // some thread has 10 groups with revenue >= thr
};

// Revenue of lineitems [j,e); cnt of qualifying rows in *hit (nonzero iff the group exists).
template <bool CHECK> static inline int64_t revenue(const Q& q, int64_t j, int64_t e, unsigned* hit) {
    unsigned h = 0;
#ifdef HAVE_512
    __m512i sum = _mm512_setzero_si512();
    const __m512i c100 = _mm512_set1_epi64(100);
    for (; j < e; j += 8) {
        int64_t left = e - j;
        __mmask8 m = left >= 8 ? (__mmask8)0xff : (__mmask8)((1u << left) - 1);
        if (CHECK) m = _mm_mask_cmpgt_epi16_mask(m, _mm_maskz_loadu_epi16(m, q.ship + j), _mm_set1_epi16(q.d3));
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
        if (!CHECK || q.ship[j] > q.d3) { s += (int64_t)q.ep[j] * (100 - q.disc[j]); h = 1; }
    *hit = h;
    return s;
#endif
}

template <bool CHECK> static void scan(Q& q, int64_t a, int64_t b, Top<int64_t>& top) {
    const int64_t CH = 1024;
    int32_t sel[CH];
    for (; a < b; a += CH) {
        int64_t e = std::min(b, a + CH);
        // An order with cnt lineitems has revenue <= cnt*ub; below thr it cannot be in the top 10.
        int64_t t = q.thr.load(std::memory_order_relaxed), minc = 1;
        if (t > 0 && q.ub > 0) minc = std::max<int64_t>(1, (t - 1) / q.ub + 1);
        int32_t mc = (int32_t)std::min<int64_t>(minc, INT32_MAX);
        int k = 0;
        for (int64_t r = a; r < e; r++) {
            sel[k] = (int32_t)r;
            k += (int)(q.seg[q.cust[r]] == q.code) & (int)(q.off[r + 1] - q.off[r] >= mc);
        }
        for (int i = 0; i < k; i++) {
            int64_t r = sel[i];
            unsigned hit;
            int64_t v = revenue<CHECK>(q, q.off[r], q.off[r + 1], &hit);
            if (!hit || v < q.thr.load(std::memory_order_relaxed)) continue;
            if (top.add({v, r}) && top.n == 10) {
                int64_t w = top.c[9].rev, cur = q.thr.load(std::memory_order_relaxed);
                while (cur < w && !q.thr.compare_exchange_weak(cur, w, std::memory_order_relaxed)) {}
            }
        }
    }
}

int main(int argc, char** argv) {
    if (argc != 6) {
        std::fprintf(stderr, "usage: %s <store_dir> <num_threads> <segment> <orderdate bound> <shipdate bound>\n", argv[0]);
        return 2;
    }
    const int T = std::max(1, std::atoi(argv[2]));
    const std::string_view segment = argv[3];
    const int32_t D2 = parse_date(argv[4]), D3 = parse_date(argv[5]);

    adb::Store st(argv[1], {"customer.c_mktsegment", "orders.o_custkey_row", "orders.o_orderdate", "orders.o_orderkey",
                            "orders.o_shippriority", "orders.li_offsets", "lineitem.l_shipdate",
                            "lineitem.l_extendedprice", "lineitem.l_discount", "lineitem.l_orderkey_row"});
    const Table &C = st.table("customer"), &O = st.table("orders"), &L = st.table("lineitem");
    if (C.rows == 0 || O.rows == 0 || L.rows == 0) finish();
    // Guaranteed by DATA.md, verified by the loader; nothing below is right without them.
    if (!O.fact_true("pk_unique")) violated("orders.pk_unique (group = order)");
    if (!O.fact_true("fk_valid.o_custkey")) violated("orders.fk_valid.o_custkey");
    if (!L.fact_true("fk_valid.l_orderkey")) violated("lineitem.fk_valid.l_orderkey");

    const Column &seg = C.col("c_mktsegment"), &od = O.col("o_orderdate"), &cr = O.col("o_custkey_row");
    const Column &sh = L.col("l_shipdate"), &ep = L.col("l_extendedprice"), &di = L.col("l_discount");
    const Column& sp = O.col("o_shippriority");
    g_od = &od;
    g_ok = &O.col("o_orderkey");
    const int32_t* cust = cr.data<int32_t>();

    if (D2 <= od.min || D3 >= sh.max) finish();  // nothing qualifies (exact column min/max)

    // Customer predicate: dictionary codes directly, or a byte per customer.
    const uint8_t* segp;
    uint8_t code;
    std::vector<uint8_t> flag;
    int64_t dc = seg.enc == adb::Enc::Dict ? seg.dict_find(segment) : 0;
    if (dc < 0) finish();
    if (seg.enc == adb::Enc::Dict && seg.width == 1) {
        segp = seg.data<uint8_t>();
        code = (uint8_t)dc;
    } else {
        flag.resize((size_t)C.rows);
        for (int64_t i = 0; i < C.rows; i++) flag[i] = seg.enc == adb::Enc::Dict ? seg.get(i) == dc : seg.str(i) == segment;
        segp = flag.data();
        code = 1;
    }

    // Fast-path conditions, all from this store's catalog.
    i128 hi_line = 0, abs_line = 0;  // corners of the (price, discount) box bound ep*(100-disc)
    for (int64_t p : {ep.min, ep.max})
        for (int64_t d : {di.min, di.max}) {
            i128 v = (i128)p * (100 - d);
            hi_line = std::max(hi_line, v);
            abs_line = std::max(abs_line, v < 0 ? -v : v);
        }
    const bool has_off = O.fact_true("li_offsets") && L.fact_true("clustered_by_order") && O.has("li_offsets");
    const bool fast = has_off && od.sorted && sh.width == 2 && ep.width == 4 && di.width == 1 && sh.min > INT16_MIN &&
                      abs_line <= (i128)INT64_MAX / L.rows;  // no int64 overflow in any sum

    if (!fast) {  // general path: any widths, any row order, 128-bit sums
        const int32_t* lo = L.col("l_orderkey_row").data<int32_t>();
        std::vector<uint8_t> f((size_t)O.rows);  // 1 = order qualifies, 2 = has a qualifying lineitem
        std::vector<i128> rev((size_t)O.rows);
        for (int64_t r = 0; r < O.rows; r++) f[r] = od.get(r) < D2 && segp[cust[r]] == code;
        for (int64_t i = 0; i < L.rows; i++) {
            int32_t r = lo[i];
            if (f[r] && sh.get(i) > D3) { rev[r] += (i128)ep.get(i) * (100 - di.get(i)); f[r] |= 2; }
        }
        Top<i128> top;
        for (int64_t r = 0; r < O.rows; r++)
            if (f[r] & 2) top.add({rev[r], r});
        print(top, sp);
        finish();
    }

    Q q;
    q.cust = cust;
    q.off = O.col("li_offsets").data<int32_t>();
    if (q.off[0] != 0 || q.off[O.rows] != L.rows) violated("li_offsets covers lineitem");
    q.ship = sh.data<int16_t>();
    q.ep = ep.data<int32_t>();
    q.disc = di.data<int8_t>();
    q.seg = segp;
    q.code = code;
    q.d3 = (int16_t)std::max<int64_t>(D3, sh.min - 1);  // D3 < sh.max <= INT16_MAX was checked above
    q.ub = (int64_t)hi_line;

    auto lower = [&](int64_t v) {  // first order row with o_orderdate >= v
        int64_t a = 0, b = O.rows;
        while (a < b) { int64_t m = (a + b) / 2; if (od.get(m) < v) a = m + 1; else b = m; }
        return a;
    };
    // [begin, split): l_shipdate must be tested; [split, end): every lineitem ships after D3.
    int64_t end = lower(D2), begin = 0, split = end;
    long long slo, shi;
    std::string spread = L.fact("spread.l_shipdate-o_orderdate");
    if (std::sscanf(spread.c_str(), "%lld,%lld", &slo, &shi) == 2) {
        begin = std::min(end, lower((int64_t)D3 + 1 - shi));
        split = std::max(begin, std::min(end, lower((int64_t)D3 + 1 - slo)));
    }
    if (begin >= end) finish();

    const int64_t MORSEL = 8192;
    const int64_t n = end - begin, nm = (n + MORSEL - 1) / MORSEL;
    const int nt = (int)std::min<int64_t>(T, std::max<int64_t>(1, n / 16384));
    std::atomic<int64_t> next{0};
    std::vector<Top<int64_t>> tops((size_t)nt);
    auto work = [&](int id) {
        Top<int64_t> top;
        for (int64_t m; (m = next.fetch_add(1, std::memory_order_relaxed)) < nm;) {
            int64_t a = begin + m * MORSEL, b = std::min(end, a + MORSEL), s = std::max(a, std::min(b, split));
            scan<true>(q, a, s, top);
            scan<false>(q, s, b, top);
        }
        tops[id] = top;
    };
    std::vector<std::thread> th;
    for (int i = 1; i < nt; i++) th.emplace_back(work, i);
    work(0);
    for (auto& t : th) t.join();
    Top<int64_t> res;
    for (auto& t : tops)
        for (int i = 0; i < t.n; i++) res.add(t.c[i]);
    print(res, sp);
    finish();
}
