// q09.cpp -- TPC-H Q9 (product type profit measure) on an AgentDB store.
//
//   SELECT n_name, year(o_orderdate), sum(l_extendedprice*(1-l_discount) - ps_supplycost*l_quantity)
//   FROM part, supplier, lineitem, partsupp, orders, nation  (all FK joins)  WHERE p_name LIKE '%green%'
//   GROUP BY 1,2 ORDER BY 1, 2 DESC
//
// Plan
//   Phase A (parallel over part rows): substring search "green" in p_name (AVX-512); for each matching part
//           set the bits of its partsupp rows [ps_offsets[p], ps_offsets[p+1]) in a bitset over partsupp rows.
//           (generic fallback: green[] byte per part, then a pass over ps_partkey_row.)
//   Phase B (parallel over 16384-row lineitem morsels): r = l_partsupp_row[i]; if bit(r)   (AVX-512 gather)
//           amount = ep*(100-disc) - ps_supplycost[r]*qty   (exact, units of 1/10000)
//           nation group = sgroup[ps_suppkey_row[r]]       (supplier = partsupp's supplier = l_suppkey)
//           year: lineitem is clustered by order in orders' row order and o_orderdate is sorted, so
//                 each order year is one contiguous lineitem row range (computed by binary search).
//   Output: groups by n_name (byte order), year descending.
//
// Process structure (wall time at 32 threads is ~1 ms, so start-up matters):
//   * main starts one thread at once; threads spawn the rest as a binomial tree on preallocated stacks,
//     concurrently with main parsing the catalog and mapping the columns (lazy store, only used files).
//   * main publishes the set-up in stages (release/acquire on Ctx::stage): 1 = lineitem columns mapped
//     (threads pre-touch the pages of their own phase-B range), 2 = phase-A inputs ready, 3 = everything.
//   * phase B starts when all phase-A *chunks* are done, not when all threads have arrived; the result is
//     ready when all lineitem morsels are done (counter); main then writes and _exit()s without joining.
#include "store.h"

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

#include <immintrin.h>
#include <pthread.h>
#include <sched.h>
#include <sys/mman.h>
#include <unistd.h>

using i128 = __int128;
using u128 = unsigned __int128;   // 128-bit sums are accumulated modulo 2^128 (well defined): exact whenever the total fits

[[noreturn]] static void assumption(const char* what) {
    std::fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    _exit(3);
}

static inline void cpu_relax(int& spins) { if (++spins < 2048) _mm_pause(); else sched_yield(); }

static inline bool bit_test(const uint64_t* bits, uint32_t r) { return (bits[r >> 6] >> (r & 63)) & 1; }

// Fast kernel: TPC-H widths (ep int32, disc int8, qty int16, cost int32), all FKs valid, fixed year index yi
// for rows [b, e). sel: scratch for >= (e-b)+16 int32.
template <class ACC>
static inline void fast_range(int64_t b, int64_t e, int yi, int ny, const int32_t* __restrict psr,
                              const int32_t* __restrict ep, const int8_t* __restrict disc, const int16_t* __restrict qty,
                              const int32_t* __restrict cost, const int32_t* __restrict pssupp,
                              const int32_t* __restrict sgroup, const uint64_t* __restrict bits,
                              ACC* __restrict acc, int64_t* __restrict cnt, int32_t* __restrict sel) {
    int64_t i = b;
    int nsel = 0;
#if defined(__AVX512F__)
    {
        const int* bits32 = (const int*)bits;
        const __m512i c31 = _mm512_set1_epi32(31), one = _mm512_set1_epi32(1);
        const __m512i iota = _mm512_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15);
        constexpr int64_t PF = 1024;   // software prefetch distance (rows): 4 KB ahead in psr/ep (HW prefetch stops at 4 KB pages)
        for (; i + 16 <= e; i += 16) {
            _mm_prefetch((const char*)(psr + i + PF), _MM_HINT_T0);
            _mm_prefetch((const char*)(ep + i + PF), _MM_HINT_T0);
            if ((i & 31) == 0) _mm_prefetch((const char*)(qty + i + PF), _MM_HINT_T0);
            if ((i & 63) == 0) _mm_prefetch((const char*)(disc + i + PF), _MM_HINT_T0);
            __m512i r = _mm512_loadu_si512((const void*)(psr + i));
            __m512i w = _mm512_i32gather_epi32(_mm512_srli_epi32(r, 5), bits32, 4);
            __m512i sh = _mm512_srlv_epi32(w, _mm512_and_si512(r, c31));
            __mmask16 m = _mm512_test_epi32_mask(sh, one);
            __m512i idx = _mm512_add_epi32(iota, _mm512_set1_epi32((int)(i - b)));
            _mm512_storeu_si512((void*)(sel + nsel), _mm512_maskz_compress_epi32(m, idx));
            nsel += __builtin_popcount((unsigned)m);
        }
    }
#endif
    for (; i < e; i++) { sel[nsel] = (int32_t)(i - b); nsel += bit_test(bits, (uint32_t)psr[i]); }
    for (int k = 0; k < nsel; k++) {
        int64_t j = b + sel[k];
        uint32_t r = (uint32_t)psr[j];
        ACC amt = (ACC)((int64_t)ep[j] * (int64_t)(100 - disc[j])) - (ACC)((int64_t)cost[r] * (int64_t)qty[j]);
        int g = sgroup[pssupp[r]] * ny + yi;
        acc[g] += amt;
        cnt[g]++;
    }
}

struct alignas(64) MRange { std::atomic<int64_t> next; int64_t begin, end; };

// State shared with the workers. Fields of stage k are written by main before stage.store(k, release) and
// read by workers only after stage.load(acquire) >= k.
struct Ctx {
    int T = 1;
    std::atomic<int> stage{0};
    char* stacks = nullptr;
    size_t stack_size = (size_t)1 << 20;
    // stage 1: lineitem scan columns, morsel ranges
    const adb::Column *lpsr = nullptr, *lep = nullptr, *ldisc = nullptr, *lqty = nullptr;
    int64_t Lrows = 0, nlm = 0;
    static constexpr int64_t LB = 16384;          // lineitem morsel (rows)
    std::unique_ptr<MRange[]> mr;                 // T contiguous home ranges of morsels
    // stage 2: phase A
    const adb::Column* pname = nullptr;
    int64_t Prows = 0, npch = 0;
    static constexpr int64_t PCH = 4096;          // part rows per phase-A chunk
    bool use_psoff = false;
    const int32_t* psoffv = nullptr;
    uint64_t* bits = nullptr;                     // bitset over partsupp rows: part of the row is 'green'
    int64_t nwords = 0, PSN = 0;
    std::vector<uint8_t> green;                   // generic path only
    std::atomic<int64_t> nextA{0}, doneA{0};
    // stage 3: phase B
    bool fast = false, use64 = false, yearseg = false;
    int ny = 0, ymin = 0;
    size_t NKP = 0;
    std::vector<int64_t> seg;                     // lineitem row where year ymin+k starts (yearseg)
    std::vector<int32_t> sgroup;                  // supplier row -> nation group
    std::vector<int32_t> year_lut;                // generic: o_orderdate - od.min -> year index
    const adb::Column *pscost = nullptr, *pssupp = nullptr, *od = nullptr;
    const int32_t *pspartv = nullptr, *lokv = nullptr;   // generic path only
    int64_t Srows = 0, Orows = 0, npsw = 0;
    static constexpr int64_t PSW = 4096;          // partsupp bitset words per generic phase-A2 chunk
    std::atomic<int64_t> nextA2{0}, doneA2{0};
    std::vector<int64_t> acc64all, cntall;
    std::vector<u128> acc128all;
    std::atomic<int64_t> doneB{0};                // completed lineitem morsels
};
static Ctx* g_ctx = nullptr;

static void worker(int tid);

// ---------------- thread start-up: binomial tree over ids 1..T-1 (main = id 0 starts only id 1) ----------------
static void* thread_body(void* a);
static void spawn_one(int id) {
    Ctx& c = *g_ctx;
    pthread_attr_t at;
    pthread_attr_init(&at);
    pthread_attr_setdetachstate(&at, PTHREAD_CREATE_DETACHED);
    if (!c.stacks || pthread_attr_setstack(&at, c.stacks + (size_t)id * c.stack_size, c.stack_size) != 0)
        pthread_attr_setstacksize(&at, c.stack_size);
    pthread_t t;
    if (pthread_create(&t, &at, thread_body, (void*)(intptr_t)id) != 0) { std::fprintf(stderr, "pthread_create failed\n"); _exit(1); }
    pthread_attr_destroy(&at);
}
static void spawn_children(int id) {   // virtual index v = id-1 in [0, M), M = T-1
    const int M = g_ctx->T - 1, v = id - 1;
    const int block = v == 0 ? M : (v & -v);
    int h = 1;
    while (h < block) h <<= 1;
    for (h >>= 1; h >= 1; h >>= 1)
        if (v + h < M) spawn_one(v + h + 1);
}
static void* thread_body(void* a) {
    int id = (int)(intptr_t)a;
    spawn_children(id);
    worker(id);
    return nullptr;
}

// Map the pages of one lineitem morsel ahead of use: one read per 4 KB page (kernel fault-around maps 64 KB).
static void touch_morsel(const Ctx& c, int64_t m) {
    int64_t b = m * Ctx::LB, n = std::min(c.Lrows, b + Ctx::LB) - b;
    auto touch = [](const void* p, size_t bytes) {
        const char* a = (const char*)((uintptr_t)p & ~(uintptr_t)4095);
        const char* e = (const char*)p + bytes;
        unsigned s = 0;
        for (; a < e; a += 4096) s += *(const volatile char*)a;
        (void)s;
    };
    for (const adb::Column* col : {c.lpsr, c.lep, c.ldisc, c.lqty})
        touch((const char*)col->values + b * col->width, (size_t)n * (size_t)col->width);
}

static int64_t grab(Ctx& c, int tid) {   // own home range first, then steal
    for (int k = 0; k < c.T; k++) {
        MRange& r = c.mr[(tid + k) % c.T];
        if (r.next.load(std::memory_order_relaxed) >= r.end) continue;
        int64_t m = r.next.fetch_add(1, std::memory_order_relaxed);
        if (m < r.end) return m;
    }
    return -1;
}

static void mark_part(Ctx& c, int64_t p) {
    if (c.use_psoff) {
        int64_t a = c.psoffv[p], b = c.psoffv[p + 1];
        while (a < b) {
            int64_t w = a >> 6, lo = a & 63;
            int64_t hi = std::min<int64_t>(64, lo + (b - a));
            uint64_t m = (hi - lo == 64) ? ~0ull : (((1ull << (hi - lo)) - 1) << lo);
            __atomic_fetch_or(&c.bits[w], m, __ATOMIC_RELAXED);
            a += hi - lo;
        }
    } else {
        c.green[p] = 1;
    }
}

// Phase A chunk: part rows [pb, pe), p_name LIKE '%green%'.
static void phase_a_chunk(Ctx& c, int64_t pb, int64_t pe) {
    static const char needle[] = "green";
    const size_t NL = 5;
    const adb::Column& pname = *c.pname;
    if (pname.enc == adb::Enc::Str) {
        const char* txt = (const char*)pname.values;
        auto scan = [&](auto* off) {
            uint64_t cur = off[pb], end = off[pe];
            int64_t r = pb;          // current row: off[r] <= candidate position
            uint64_t skip = cur;     // candidates below skip belong to an already-matched row
            auto cand = [&](uint64_t p) {   // full "green" at text position p (p + NL <= end)
                if (p < skip) return;
                while ((uint64_t)off[r + 1] <= p) r++;
                if (p + NL <= (uint64_t)off[r + 1]) { mark_part(c, r); skip = off[r + 1]; }
            };
            uint64_t pos = cur;
#if defined(__AVX512BW__)
            const __m512i vg = _mm512_set1_epi8('g'), vn = _mm512_set1_epi8('n');
            for (; pos + 64 + NL - 1 <= end; pos += 64) {
                __m512i a = _mm512_loadu_si512((const void*)(txt + pos));
                __m512i z = _mm512_loadu_si512((const void*)(txt + pos + NL - 1));
                uint64_t m = _mm512_cmpeq_epi8_mask(a, vg) & _mm512_cmpeq_epi8_mask(z, vn);
                while (m) {
                    uint64_t p = pos + (uint64_t)__builtin_ctzll(m);
                    m &= m - 1;
                    if (txt[p + 1] == 'r' && txt[p + 2] == 'e' && txt[p + 3] == 'e') cand(p);
                }
            }
#endif
            for (; pos + NL <= end; pos++)
                if (std::memcmp(txt + pos, needle, NL) == 0) cand(pos);
        };
        if (pname.width == 4) scan((const uint32_t*)pname.offsets); else scan((const uint64_t*)pname.offsets);
    } else {
        for (int64_t p = pb; p < pe; p++)
            if (pname.str(p).find(std::string_view(needle, NL)) != std::string_view::npos) mark_part(c, p);
    }
}

static void worker(int tid) {
    Ctx& c = *g_ctx;
    int spins = 0;
    while (c.stage.load(std::memory_order_acquire) < 1) cpu_relax(spins);
    int64_t pf = c.mr[tid].begin, pfe = c.mr[tid].end;   // pre-touch cursor in the home range
    while (c.stage.load(std::memory_order_acquire) < 2) { if (pf < pfe) touch_morsel(c, pf++); else cpu_relax(spins); }

    // ---------- phase A ----------
    for (;;) {
        int64_t k = c.nextA.fetch_add(1, std::memory_order_relaxed);
        if (k >= c.npch) break;
        phase_a_chunk(c, k * Ctx::PCH, std::min(c.Prows, (k + 1) * Ctx::PCH));
        c.doneA.fetch_add(1, std::memory_order_acq_rel);
    }
    // wait for every phase-A chunk (not every thread) and the rest of the set-up; keep pre-touching meanwhile
    while (c.doneA.load(std::memory_order_acquire) < c.npch || c.stage.load(std::memory_order_acquire) < 3) {
        if (pf < pfe) touch_morsel(c, pf++); else cpu_relax(spins);
    }
    if (!c.use_psoff) {   // generic phase A2: bitset over partsupp rows from green[ps_partkey_row]
        for (;;) {
            int64_t k = c.nextA2.fetch_add(1, std::memory_order_relaxed);
            if (k >= c.npsw) break;
            for (int64_t w = k * Ctx::PSW; w < std::min(c.nwords, (k + 1) * Ctx::PSW); w++) {
                uint64_t m = 0;
                for (int64_t j = 0; j < 64; j++) {
                    int64_t r = w * 64 + j;
                    if (r >= c.PSN) break;
                    int32_t p = c.pspartv[r];
                    if (p >= 0 && p < c.Prows && c.green[p]) m |= 1ull << j;
                }
                c.bits[w] = m;
            }
            c.doneA2.fetch_add(1, std::memory_order_acq_rel);
        }
        while (c.doneA2.load(std::memory_order_acquire) < c.npsw) cpu_relax(spins);
    }

    // ---------- phase B: lineitem scan ----------
    int64_t* cnt = c.cntall.data() + (size_t)tid * c.NKP;
    const int ny = c.ny;
    const int32_t* psr = c.lpsr->data<int32_t>();
    const int32_t* pss = c.pssupp->data<int32_t>();
    if (c.fast) {
        const int32_t* ep = c.lep->data<int32_t>();
        const int8_t* disc = c.ldisc->data<int8_t>();
        const int16_t* qty = c.lqty->data<int16_t>();
        const int32_t* cost = c.pscost->data<int32_t>();
        const int32_t* sg = c.sgroup.data();
        constexpr int64_t SUB = 2048;
        int32_t sel[SUB + 32];
        auto run = [&](auto* acc) {
            for (;;) {
                int64_t m = grab(c, tid);
                if (m < 0) break;
                int64_t b = m * Ctx::LB, e = std::min(c.Lrows, b + Ctx::LB);
                int k = (int)(std::upper_bound(c.seg.begin(), c.seg.end(), b) - c.seg.begin()) - 1;
                while (b < e) {
                    while (c.seg[k + 1] <= b) k++;
                    int64_t se = std::min(e, std::min(c.seg[k + 1], b + SUB));
                    fast_range(b, se, k, ny, psr, ep, disc, qty, cost, pss, sg, c.bits, acc, cnt, sel);
                    b = se;
                }
                c.doneB.fetch_add(1, std::memory_order_release);
            }
        };
        if (c.use64) run(c.acc64all.data() + (size_t)tid * c.NKP);
        else run(c.acc128all.data() + (size_t)tid * c.NKP);
    } else {
        // generic path: any widths, unresolved FKs skipped (inner join), year per row if no segments
        u128* acc = c.acc128all.data() + (size_t)tid * c.NKP;
        const adb::Column &lep = *c.lep, &ldisc = *c.ldisc, &lqty = *c.lqty, &pscost = *c.pscost, &od = *c.od;
        std::vector<int64_t> bep(Ctx::LB), bd(Ctx::LB), bq(Ctx::LB);
        for (;;) {
            int64_t m = grab(c, tid);
            if (m < 0) break;
            int64_t b = m * Ctx::LB, e = std::min(c.Lrows, b + Ctx::LB), n = e - b;
            lep.decode(b, n, bep.data()); ldisc.decode(b, n, bd.data()); lqty.decode(b, n, bq.data());
            int k = 0;
            for (int64_t i = b; i < e; i++) {
                int32_t r = psr[i];
                if (r < 0 || r >= c.PSN || !bit_test(c.bits, (uint32_t)r)) continue;
                int32_t s = pss[r];
                if (s < 0 || s >= c.Srows) continue;
                int32_t g = c.sgroup[s];
                if (g < 0) continue;
                int yi;
                if (c.yearseg) {
                    while (c.seg[k + 1] <= i) k++;
                    yi = k;
                } else {
                    int32_t o = c.lokv[i];
                    if (o < 0 || o >= c.Orows) continue;
                    int64_t d = od.get(o);
                    yi = c.year_lut.empty() ? adb::year_of((int32_t)d) - c.ymin : c.year_lut[d - od.min];
                }
                int64_t j = i - b;
                // |values| < 1e15 (DECIMAL(15,2) in hundredths) => each product < 1e30 fits i128
                u128 amt = (u128)((i128)bep[j] * (i128)(100 - bd[j]) - (i128)pscost.get(r) * (i128)bq[j]);
                acc[(size_t)g * ny + yi] += amt;
                cnt[(size_t)g * ny + yi]++;
            }
            c.doneB.fetch_add(1, std::memory_order_release);
        }
    }
}

static void write_all(const std::string& out) {
    for (size_t w = 0; w < out.size();) {
        ssize_t k = ::write(1, out.data() + w, out.size() - w);
        if (k <= 0) { if (k < 0 && errno == EINTR) continue; _exit(1); }
        w += (size_t)k;
    }
}

int main(int argc, char** argv) {
    if (argc < 3) { std::fprintf(stderr, "usage: %s <store_dir> <num_threads>\n", argv[0]); return 2; }
    int T = std::atoi(argv[2]);
    if (T < 1) T = 1;
    // Use at most one thread per physical core (online CPUs / 2, assuming 2-way SMT; never more than asked):
    // the lineitem scan is memory-bandwidth-bound, SMT siblings add no bandwidth, and on the shared machine 32
    // threads measured slower than 16 (min 1.07-1.13 vs 0.92-1.00 ms, median 1.4-1.6 vs 1.1 ms at SF1).
    {
        cpu_set_t cs;
        if (sched_getaffinity(0, sizeof cs, &cs) == 0) {
            int ncpu = CPU_COUNT(&cs);
            int cap = ncpu >= 2 ? ncpu / 2 : 1;
            if (T > cap) T = cap;
        }
    }
    static Ctx ctx;
    Ctx& c = ctx;
    g_ctx = &c;
    c.T = T;
    if (T > 1) {   // start the thread tree first: it grows while main parses the catalog and maps columns
        void* m = mmap(nullptr, (size_t)T * c.stack_size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
        c.stacks = m == MAP_FAILED ? nullptr : (char*)m;
        spawn_one(1);
    }

    adb::Store st(argv[1], /*populate=*/false, /*lazy=*/true);   // map only the columns we use (st.need)
    const adb::Table& P = st.table("part");
    const adb::Table& S = st.table("supplier");
    const adb::Table& PS = st.table("partsupp");
    const adb::Table& L = st.table("lineitem");
    const adb::Table& O = st.table("orders");
    const adb::Table& N = st.table("nation");

    // ---------------- stage 1: lineitem columns + morsel ranges ----------------
    c.lpsr = &st.need("lineitem", "l_partsupp_row");
    c.lep = &st.need("lineitem", "l_extendedprice");
    c.ldisc = &st.need("lineitem", "l_discount");
    c.lqty = &st.need("lineitem", "l_quantity");
    if (c.lpsr->width != 4 || c.lpsr->enc != adb::Enc::Int) assumption("l_partsupp_row is int32");
    for (const adb::Column* col : {c.lep, c.ldisc, c.lqty})
        if (col->enc != adb::Enc::Int) assumption("lineitem decimal columns are Int-encoded");
    c.Lrows = L.rows;
    c.nlm = (L.rows + Ctx::LB - 1) / Ctx::LB;
    c.mr.reset(new MRange[T]);
    for (int t = 0; t < T; t++) { c.mr[t].begin = c.nlm * t / T; c.mr[t].end = c.nlm * (t + 1) / T; c.mr[t].next.store(c.mr[t].begin, std::memory_order_relaxed); }
    c.stage.store(1, std::memory_order_release);

    // ---------------- stage 2: phase-A inputs ----------------
    c.pname = &st.need("part", "p_name");
    c.Prows = P.rows;
    c.npch = (P.rows + Ctx::PCH - 1) / Ctx::PCH;
    c.PSN = PS.rows;
    c.use_psoff = P.fact_true("ps_offsets") && P.col("ps_offsets").enc == adb::Enc::Int && P.col("ps_offsets").width == 4 &&
                  P.col("ps_offsets").n == P.rows + 1;
    if (c.use_psoff) {
        c.psoffv = st.need("part", "ps_offsets").data<int32_t>();
        if (c.psoffv[0] != 0 || c.psoffv[P.rows] != PS.rows) c.use_psoff = false;
    }
    c.nwords = (c.PSN + 63) / 64 + 1;
    c.bits = (uint64_t*)std::calloc((size_t)c.nwords, sizeof(uint64_t));
    if (!c.use_psoff) c.green.assign((size_t)P.rows, 0);
    c.stage.store(2, std::memory_order_release);

    // ---------------- stage 3: everything phase B needs ----------------
    // Join multiplicity: every FK join must hit at most one row (guaranteed by DATA.md, recorded by the loader).
    for (const adb::Table* t : {&P, &S, &PS, &O, &N})
        if (!t->fact_true("pk_unique")) assumption("pk_unique of part/supplier/partsupp/orders/nation");

    // nation groups (GROUP BY n_name: group by the string, ordered bytewise)
    const adb::Column& nname = st.need("nation", "n_name");
    std::vector<std::string> names((size_t)N.rows);
    for (int64_t r = 0; r < N.rows; r++) names[r] = std::string(nname.str(r));
    std::vector<std::string> gnames = names;
    std::sort(gnames.begin(), gnames.end());
    gnames.erase(std::unique(gnames.begin(), gnames.end()), gnames.end());
    const int NG = (int)gnames.size();
    std::vector<int32_t> ngroup((size_t)N.rows);
    for (int64_t r = 0; r < N.rows; r++)
        ngroup[r] = (int32_t)(std::lower_bound(gnames.begin(), gnames.end(), names[r]) - gnames.begin());

    // supplier row -> nation group (-1 if unresolved)
    const adb::Column& snr = st.need("supplier", "s_nationkey_row");
    if (snr.width != 4) assumption("s_nationkey_row width 4");
    const int32_t* snrv = snr.data<int32_t>();
    c.Srows = S.rows;
    c.sgroup.resize((size_t)S.rows + 1);
    bool sgroup_ok = true;
    for (int64_t s = 0; s < S.rows; s++) {
        int32_t r = snrv[s];
        if (r < 0 || r >= N.rows) { c.sgroup[s] = -1; sgroup_ok = false; } else c.sgroup[s] = ngroup[r];
    }

    if (O.rows == 0 || L.rows == 0 || NG == 0) _exit(0);   // empty result (no row can join)

    // years
    const adb::Column& od = st.need("orders", "o_orderdate");
    c.od = &od;
    c.Orows = O.rows;
    c.ymin = adb::year_of((int32_t)od.min);
    const int ymax = adb::year_of((int32_t)od.max);
    c.ny = ymax - c.ymin + 1;
    const int ny = c.ny;
    const int NK = NG * ny;

    // Year segments of lineitem rows (fast path): needs o_orderdate sorted, lineitem clustered in orders' row
    // order, every lineitem with its order (li_offsets fact), and consistent CSR ends.
    c.yearseg = od.sorted && O.fact_true("li_offsets") && L.fact_true("clustered_by_order") &&
                O.col("li_offsets").enc == adb::Enc::Int && O.col("li_offsets").width == 4 && O.col("li_offsets").n == O.rows + 1;
    c.seg.assign((size_t)ny + 1, 0);
    if (c.yearseg) {
        const int32_t* off = st.need("orders", "li_offsets").data<int32_t>();
        if (off[0] != 0 || off[O.rows] != L.rows) c.yearseg = false;
        else {
            for (int k = 0; k <= ny; k++) {
                int32_t d0 = adb::days_from_civil(c.ymin + k, 1, 1);
                int64_t a = 0, bnd = O.rows;   // lower_bound in sorted o_orderdate
                while (a < bnd) { int64_t m = (a + bnd) / 2; if (od.get(m) < d0) a = m + 1; else bnd = m; }
                c.seg[k] = off[a];
            }
            if (c.seg[0] != 0 || c.seg[ny] != L.rows) c.yearseg = false;
        }
    }

    c.pssupp = &st.need("partsupp", "ps_suppkey_row");
    c.pscost = &st.need("partsupp", "ps_supplycost");
    if (c.pssupp->width != 4 || PS.col("ps_partkey_row").width != 4 || L.col("l_orderkey_row").width != 4)
        assumption("rowid width 4");
    if (c.pscost->enc != adb::Enc::Int) assumption("ps_supplycost is Int-encoded");
    const adb::Column &lep = *c.lep, &ldisc = *c.ldisc, &lqty = *c.lqty, &pscost = *c.pscost;

    const bool fks_ok = sgroup_ok && PS.fact_true("fk_valid.ps_suppkey") && PS.fact_true("fk_valid.ps_partkey") &&
                        L.fact_true("fk_valid.l_partkey,l_suppkey") && L.fact_true("fk_valid.l_orderkey") &&
                        S.fact_true("fk_valid.s_nationkey");
    const bool widths_fast = lep.width == 4 && ldisc.width == 1 && lqty.width == 2 && pscost.width == 4;
    c.fast = fks_ok && widths_fast && c.yearseg;

    // generic-path-only columns
    if (!c.use_psoff) c.pspartv = st.need("partsupp", "ps_partkey_row").data<int32_t>();
    if (!c.yearseg) {
        c.lokv = st.need("lineitem", "l_orderkey_row").data<int32_t>();
        if (od.max - od.min < (1 << 24)) {
            c.year_lut.resize((size_t)(od.max - od.min + 1));
            for (int64_t d = od.min; d <= od.max; d++) c.year_lut[d - od.min] = adb::year_of((int32_t)d) - c.ymin;
        }
    }
    c.npsw = (c.nwords + Ctx::PSW - 1) / Ctx::PSW;

    // Accumulator choice: per-row |amount| bound R (1/10000 units, < ~2e30 for DECIMAL(15,2)); int64 sums are safe
    // iff R * rows < 2^62 (tested by division, no overflow). Otherwise unsigned 128-bit modular sums.
    auto mabs = [](int64_t a, int64_t b) -> i128 { i128 x = a < 0 ? -(i128)a : a, y = b < 0 ? -(i128)b : b; return x > y ? x : y; };
    const i128 R = mabs(lep.min, lep.max) * mabs(100 - ldisc.min, 100 - ldisc.max) + mabs(pscost.min, pscost.max) * mabs(lqty.min, lqty.max);
    c.use64 = c.fast && R < ((i128)1 << 62) / (i128)std::max<int64_t>(1, L.rows);

    // per-thread accumulators, padded to cache lines (no heap allocation inside the fast-path workers)
    c.NKP = ((size_t)NK + 7) & ~(size_t)7;
    c.acc64all.assign(c.use64 ? (size_t)T * c.NKP : 0, 0);
    c.acc128all.assign(c.use64 ? 0 : (size_t)T * c.NKP, 0);
    c.cntall.assign((size_t)T * c.NKP, 0);
    c.stage.store(3, std::memory_order_release);

    worker(0);
    {   // every morsel's partial sums are published (release) before doneB counts it
        int spins = 0;
        while (c.doneB.load(std::memory_order_acquire) < c.nlm) cpu_relax(spins);
    }

    // ---------------- merge + output ----------------
    std::vector<u128> tot((size_t)NK, 0);
    std::vector<int64_t> tcnt((size_t)NK, 0);
    for (int t = 0; t < T; t++) {
        for (int k = 0; k < NK; k++) {
            size_t x = (size_t)t * c.NKP + k;
            tot[k] += c.use64 ? (u128)(i128)c.acc64all[x] : c.acc128all[x];
            tcnt[k] += c.cntall[x];
        }
    }
    std::string out;
    out.reserve((size_t)NK * 48);
    char buf[64];
    for (int g = 0; g < NG; g++) {
        for (int yi = ny - 1; yi >= 0; yi--) {
            size_t k = (size_t)g * ny + yi;
            if (!tcnt[k]) continue;
            out += gnames[g];
            out += '|';
            out += std::to_string(c.ymin + yi);
            out += '|';
            i128 v = (i128)tot[k];   // two's complement reinterpretation (GCC: modular)
            bool neg = v < 0;
            unsigned __int128 a = neg ? (unsigned __int128)(-v) : (unsigned __int128)v;
            unsigned __int128 ip = a / 10000;
            unsigned fr = (unsigned)(a % 10000);
            int p = 63; buf[p] = 0;
            do { buf[--p] = char('0' + (unsigned)(ip % 10)); ip /= 10; } while (ip);
            if (neg) out += '-';
            out += (buf + p);
            out += '.';
            char f[5] = {char('0' + fr / 1000), char('0' + fr / 100 % 10), char('0' + fr / 10 % 10), char('0' + fr % 10), 0};
            out += f;
            out += '\n';
        }
    }
    write_all(out);
    _exit(0);   // other threads may still be starting up (they have no work left); skip destructors
}
