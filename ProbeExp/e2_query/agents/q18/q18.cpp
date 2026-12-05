// q18.cpp -- TPC-H Q18 (large volume customer) on an AgentDB store.
//   ./q18 <store_dir> <num_threads>
// Plan (fast path, fact orders.li_offsets=1): order-at-a-time over the orders CSR (li_offsets) -> per-order
// sum(l_quantity) of its contiguous lineitem range; orders whose line count * max(l_quantity) cannot exceed the
// threshold are skipped without touching l_quantity. Qualifying orders -> customer via o_custkey_row, top-100.
// General path (no CSR fact): per-order-row sums via l_orderkey_row with atomic adds.
#include "store_q18.h"

#include <algorithm>
#include <cmath>
#include <atomic>
#include <thread>
#include <unistd.h>
#if defined(__AVX512F__) && defined(__AVX512BW__) && defined(__AVX512VL__)
#include <immintrin.h>
#define Q18_AVX512 1
#endif

namespace {

struct Cand { int64_t price; int32_t date; int32_t row; int64_t okey; int64_t qsum; };

[[noreturn]] void violated(const char* what) {
    std::fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    std::exit(3);
}

constexpr int64_t THRESH = 300 * adb::SCALE;   // HAVING sum(l_quantity) > 300  (hundredths)

// Fast path kernel: orders rows [r0, r1), CSR offsets off, quantities q.
template <class Q>
void scan_csr(const int32_t* off, const Q* q, int64_t r0, int64_t r1, int64_t mincnt, std::vector<std::pair<int32_t, int64_t>>& out) {
    for (int64_t r = r0; r < r1; r++) {
        const int32_t b = off[r], e = off[r + 1];
        if (e - b < mincnt) continue;
        int64_t s = 0;
        for (int32_t j = b; j < e; j++) s += q[j];
        if (s > THRESH) out.emplace_back((int32_t)r, s);
    }
}

#ifdef Q18_AVX512
// int16 quantities, AVX-512: phase 1 compresses (start,count,row) of orders with count >= mincnt (branch-free),
// phase 2 sums each candidate's contiguous quantity range with one masked load.
struct Buf { std::vector<int32_t> st, cn, rw; };
void scan_csr16(const int32_t* off, const int16_t* q, int64_t r0, int64_t r1, int32_t mincnt, Buf& B,
                std::vector<std::pair<int32_t, int64_t>>& out) {
    const int64_t n = r1 - r0;
    if ((int64_t)B.st.size() < n + 16) { B.st.resize(n + 16); B.cn.resize(n + 16); B.rw.resize(n + 16); }
    int32_t *S = B.st.data(), *Cn = B.cn.data(), *R = B.rw.data();
    int64_t k = 0, r = r0;
    const __m512i vmin = _mm512_set1_epi32(mincnt);
    const __m512i iota = _mm512_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15);
    for (; r + 16 <= r1; r += 16) {
        __m512i a = _mm512_loadu_si512((const void*)(off + r));
        __m512i b = _mm512_loadu_si512((const void*)(off + r + 1));
        __m512i c = _mm512_sub_epi32(b, a);
        __mmask16 m = _mm512_cmpge_epi32_mask(c, vmin);
        _mm512_storeu_si512((void*)(S + k), _mm512_maskz_compress_epi32(m, a));
        _mm512_storeu_si512((void*)(Cn + k), _mm512_maskz_compress_epi32(m, c));
        _mm512_storeu_si512((void*)(R + k), _mm512_maskz_compress_epi32(m, _mm512_add_epi32(iota, _mm512_set1_epi32((int32_t)r))));
        k += __builtin_popcount((unsigned)m);
    }
    for (; r < r1; r++) {
        int32_t c = off[r + 1] - off[r];
        if (c >= mincnt) { S[k] = off[r]; Cn[k] = c; R[k] = (int32_t)r; k++; }
    }
    const __m128i ones8 = _mm_set1_epi16(1);
    const __m256i ones16 = _mm256_set1_epi16(1);
    for (int64_t i = 0; i < k; i++) {
        const int32_t b = S[i], c = Cn[i];
        int64_t s;
        if (c <= 8) {
            __m128i v = _mm_maskz_loadu_epi16((__mmask8)((1u << c) - 1), q + b);
            __m128i x = _mm_madd_epi16(v, ones8);
            x = _mm_add_epi32(x, _mm_shuffle_epi32(x, 0x4E));
            x = _mm_add_epi32(x, _mm_shuffle_epi32(x, 0xB1));
            s = _mm_cvtsi128_si32(x);
        } else if (c <= 16) {
            __m256i v = _mm256_maskz_loadu_epi16((__mmask16)((1u << c) - 1), q + b);
            __m256i y = _mm256_madd_epi16(v, ones16);
            __m128i x = _mm_add_epi32(_mm256_castsi256_si128(y), _mm256_extracti128_si256(y, 1));
            x = _mm_add_epi32(x, _mm_shuffle_epi32(x, 0x4E));
            x = _mm_add_epi32(x, _mm_shuffle_epi32(x, 0xB1));
            s = _mm_cvtsi128_si32(x);
        } else {
            s = 0;
            for (int32_t j = b; j < b + c; j++) s += q[j];
        }
        if (s > THRESH) out.emplace_back(R[i], s);
    }
}
#endif

template <class F>
void run_threads(int nt, F&& f) {
    if (nt <= 1) { f(0); return; }
    std::vector<std::thread> th;
    th.reserve(nt - 1);
    for (int t = 1; t < nt; t++) th.emplace_back(f, t);
    f(0);
    for (auto& x : th) x.join();
}

void put_dec(std::string& o, int64_t v) {
    char buf[32];
    uint64_t a = v < 0 ? (uint64_t)(-(v + 1)) + 1 : (uint64_t)v;
    int n = std::snprintf(buf, sizeof buf, "%s%llu.%02llu", v < 0 ? "-" : "", (unsigned long long)(a / 100), (unsigned long long)(a % 100));
    o.append(buf, n);
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 3) { std::fprintf(stderr, "usage: %s <store_dir> <num_threads>\n", argv[0]); return 2; }
    int nt = std::atoi(argv[2]);
    if (nt < 1) nt = 1;

    adb::Store st(argv[1], false,
                  {"customer.c_custkey", "customer.c_name", "orders.o_orderkey", "orders.o_totalprice", "orders.o_orderdate",
                   "orders.o_custkey_row", "orders.li_offsets", "lineitem.l_quantity", "lineitem.l_orderkey_row"});
    const adb::Table& C = st.table("customer");
    const adb::Table& O = st.table("orders");
    const adb::Table& L = st.table("lineitem");

    // Facts required by the SQL semantics we implement (DATA.md guarantees them; the loader records them).
    if (!O.fact_true("pk_unique")) violated("orders.pk_unique != 1");
    if (!C.fact_true("pk_unique")) violated("customer.pk_unique != 1");

    const adb::Column& lq = L.col("l_quantity");
    if (lq.enc != adb::Enc::Int) violated("l_quantity not Int-encoded");
    const adb::Column& ocr = O.col("o_custkey_row");
    if (ocr.enc != adb::Enc::Int || ocr.width != 4) violated("o_custkey_row not int32");

    const int64_t nO = O.rows, nL = L.rows;
    std::vector<std::pair<int32_t, int64_t>> hits;   // (orders row, sum(l_quantity))

    // CSR fast path: orders.li_offsets=1 (every lineitem has its order) and lineitem.clustered_by_order=1.
    bool csr = O.fact_true("li_offsets") && L.fact_true("clustered_by_order") && O.has("li_offsets");
    const int32_t* off = nullptr;
    if (csr) {
        const adb::Column& lo = O.col("li_offsets");
        if (lo.enc != adb::Enc::Int || lo.width != 4 || lo.n != nO + 1) csr = false;
        else {
            off = lo.data<int32_t>();
            if (nO > 0 && (off[0] != 0 || off[nO] != nL)) csr = false;   // cheap sanity check of the CSR fact
        }
    }

    if (csr && nO > 0) {
        // Orders with fewer than mincnt lines cannot exceed THRESH: cnt * max(l_quantity) <= THRESH.
        // max(l_quantity) is the exact column max recorded (fact) by the loader.
        int64_t mincnt = 0;
        if (lq.prop("max").empty()) mincnt = 0;                    // max not recorded: no pruning
        else if (lq.max <= 0) mincnt = INT64_MAX;                  // no order can have a positive sum
        else mincnt = THRESH / lq.max + 1;                         // smallest cnt with cnt*max > THRESH (<= 30001)
        if (mincnt == INT64_MAX) { /* nothing qualifies */ }
        else {
            const int64_t CH = 16384;
            const int64_t nch = (nO + CH - 1) / CH;
            // Thread count: spawning costs ~10-15 us per thread, the scan ~0.3 ns per order on one core, so the
            // wall-time optimum is about sqrt(work / spawn cost) threads (SF1: ~5, SF10: ~17), capped by num_threads.
            int64_t Tw = (int64_t)std::sqrt((double)nO / 50000.0);
            int T = (int)std::max<int64_t>(1, std::min<int64_t>({(int64_t)nt, nch, std::max<int64_t>(1, Tw)}));
            std::vector<std::vector<std::pair<int32_t, int64_t>>> part(T);
            std::atomic<int64_t> next{0};
            run_threads(T, [&](int t) {
                auto& out = part[t];
#ifdef Q18_AVX512
                Buf buf;
#endif
                for (;;) {
                    int64_t c = next.fetch_add(1, std::memory_order_relaxed);
                    if (c >= nch) break;
                    int64_t r0 = c * CH, r1 = std::min(nO, r0 + CH);
                    switch (lq.width) {
                        case 1: scan_csr(off, lq.data<int8_t>(), r0, r1, mincnt, out); break;
#ifdef Q18_AVX512
                        case 2: scan_csr16(off, lq.data<int16_t>(), r0, r1, (int32_t)mincnt, buf, out); break;
#else
                        case 2: scan_csr(off, lq.data<int16_t>(), r0, r1, mincnt, out); break;
#endif
                        case 4: scan_csr(off, lq.data<int32_t>(), r0, r1, mincnt, out); break;
                        default: scan_csr(off, lq.data<int64_t>(), r0, r1, mincnt, out); break;
                    }
                }
            });
            for (auto& p : part) hits.insert(hits.end(), p.begin(), p.end());
        }
    } else if (nO > 0) {
        // General path: sum per orders row through the resolved FK (l_orderkey_row; -1 = unresolved -> no order).
        if (!L.has("l_orderkey_row")) violated("lineitem.l_orderkey_row missing");
        const adb::Column& lor = L.col("l_orderkey_row");
        if (lor.enc != adb::Enc::Int || lor.width != 4) violated("l_orderkey_row not int32");
        const int32_t* lr = lor.data<int32_t>();
        std::vector<int64_t> sums((size_t)nO, 0);
        int64_t* S = sums.data();
        const int64_t CH = 65536;
        const int64_t nch = (nL + CH - 1) / CH;
        int T = (int)std::max<int64_t>(1, std::min<int64_t>(nt, nch));
        std::atomic<int64_t> next{0};
        run_threads(T, [&](int) {
            std::vector<int64_t> buf(CH);
            for (;;) {
                int64_t c = next.fetch_add(1, std::memory_order_relaxed);
                if (c >= nch) break;
                int64_t i0 = c * CH, n = std::min(nL, i0 + CH) - i0;
                lq.decode(i0, n, buf.data());
                for (int64_t k = 0; k < n; k++) {
                    int32_t r = lr[i0 + k];
                    if (r >= 0 && r < nO) __atomic_fetch_add(&S[r], buf[k], __ATOMIC_RELAXED);
                }
            }
        });
        for (int64_t r = 0; r < nO; r++) if (S[r] > THRESH) hits.emplace_back((int32_t)r, S[r]);
    }

    // Materialise candidates (few), join customer, sort, limit.
    const adb::Column& otp = O.col("o_totalprice");
    const adb::Column& od = O.col("o_orderdate");
    const adb::Column& ok = O.col("o_orderkey");
    const int32_t* cr = ocr.data<int32_t>();
    std::vector<Cand> cand;
    cand.reserve(hits.size());
    for (auto& h : hits) {
        int32_t c = cr[h.first];
        if (c < 0 || c >= C.rows) continue;   // unresolved customer: inner join drops the order
        cand.push_back(Cand{otp.get(h.first), (int32_t)od.get(h.first), h.first, ok.get(h.first), h.second});
    }
    auto less = [](const Cand& a, const Cand& b) {
        if (a.price != b.price) return a.price > b.price;
        if (a.date != b.date) return a.date < b.date;
        return a.okey < b.okey;
    };
    size_t k = std::min<size_t>(100, cand.size());
    std::partial_sort(cand.begin(), cand.begin() + k, cand.end(), less);

    const adb::Column& cname = C.col("c_name");
    const adb::Column& ckey = C.col("c_custkey");
    std::string o;
    o.reserve(k * 96);
    char nb[32];
    for (size_t i = 0; i < k; i++) {
        const Cand& x = cand[i];
        int32_t c = cr[x.row];
        auto nm = cname.str(c);
        o.append(nm.data(), nm.size()); o.push_back('|');
        o.append(nb, std::snprintf(nb, sizeof nb, "%lld", (long long)ckey.get(c))); o.push_back('|');
        o.append(nb, std::snprintf(nb, sizeof nb, "%lld", (long long)x.okey)); o.push_back('|');
        adb::format_date(x.date, nb); o.append(nb, 10); o.push_back('|');
        put_dec(o, x.price); o.push_back('|');
        put_dec(o, x.qsum); o.push_back('\n');
    }
    std::fwrite(o.data(), 1, o.size(), stdout);
    std::fflush(stdout);
    _exit(0);   // skip destructors (munmap, frees): the process is done
}
