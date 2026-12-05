// q09 -- TPC-H Q9 template (profit by nation and order year for parts whose name contains $1)
// on an AgentDB store.  Usage: ./q09 <store_dir> <num_threads> <substring>
//
// Plan (see REPORT.md):
//   phase A  part names -> partsupp bitset (parts whose p_name contains $1, expanded to their partsupp rows
//            via part.ps_offsets; generic path: part bitset, then a scan of partsupp.ps_partkey_row)
//            + supplier row -> nation-name group table
//   phase B  scan lineitem.l_partsupp_row, test the partsupp bitset, and for matches accumulate
//            ep*(100-disc) - ps_supplycost*qty (exact, units of 1e-4) into [nation group][order year]
//            (order year constant per 16K-row block when o_orderdate is sorted and the block's
//            l_orderkey_row zone maps to one year; else per-row o_orderdate lookup)
#include "store_q09.h"
#include "../../pathlog.h"   // [pathlog] instrumentation: PATH lines on stderr
#include <immintrin.h>

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstring>
#include <string>
#include <thread>
#include <vector>
#include <chrono>
#include <functional>

using adb::Column;
static double now_ms() { return std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now().time_since_epoch()).count(); }
static bool g_timing = false;
static double g_t0 = 0;

// Tree spawn: thread t starts 2t+1 and 2t+2 (spreads the thread-creation cost), runs g_work(tid), joins children.
static std::atomic<int> g_go{0};
static std::function<void(int)> g_work;
static int g_T = 1;
static void node_entry(int tid) {
    std::thread c1, c2;
    if (2 * tid + 1 < g_T) c1 = std::thread(node_entry, 2 * tid + 1);
    if (2 * tid + 2 < g_T) c2 = std::thread(node_entry, 2 * tid + 2);
    int n = 0;
    while (g_go.load(std::memory_order_acquire) == 0) {
        if (++n > 256) { std::this_thread::yield(); n = 0; } else __builtin_ia32_pause();
    }
    g_work(tid);
    if (c1.joinable()) c1.join();
    if (c2.joinable()) c2.join();
}
static std::thread g_c1, g_c2;   // children of the main thread (tid 0)
using adb::Table;
typedef __int128 i128;

[[noreturn]] static void violated(const char* what) {
    std::fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    std::fflush(stderr);
    std::_Exit(3);
}

// ---------------- accessors (fast typed array or generic get()) ----------------
template <class T> struct Arr {
    const T* p;
    inline int64_t operator[](int64_t i) const { return (int64_t)p[i]; }
    inline void prefetch(int64_t i) const { __builtin_prefetch(p + i); }
};
struct Gen {
    const Column* c;
    inline int64_t operator[](int64_t i) const { return c->get(i); }
    inline void prefetch(int64_t) const {}
};

static inline void spin_until(const std::atomic<int64_t>& a, int64_t v) {
    int n = 0;
    while (a.load(std::memory_order_acquire) < v) {
        if (++n > 64) { std::this_thread::yield(); n = 0; }
        else __builtin_ia32_pause();
    }
}

struct Q {
    // inputs
    std::string needle;
    int nthreads = 1;
    // part
    const Column* pname = nullptr;
    int64_t nparts = 0;
    bool fused = false;              // part.ps_offsets usable
    const int32_t* pso = nullptr;    // part.ps_offsets
    std::vector<uint64_t> pbits;     // generic path: part bitset
    // partsupp
    int64_t nps = 0;
    const int32_t* ps_part = nullptr;   // ps_partkey_row
    const int32_t* ps_supp = nullptr;   // ps_suppkey_row
    bool ps_supp_valid = true;
    bool ps_part_valid = true;
    std::atomic<int64_t> ps_matched{0};     // number of qualifying partsupp rows
    std::atomic<uint64_t>* psbits = nullptr;  // partsupp rows that qualify (part matches, supplier exists)
    int64_t psbits_words = 0;
    // supplier
    int64_t nsupp = 0;
    const int32_t* s_nat = nullptr;
    const int32_t* l_supp = nullptr;   // lineitem.l_suppkey_row, used when every l_suppkey resolved (fact)
    std::vector<int32_t> nat_grp;    // nation row -> name group
    double lsup_frac = 0.15;         // matched-partsupp fraction above which LSUP is used
    int32_t trash = 0;               // group index for suppliers whose nation is unresolved
    std::vector<int32_t> sgrp;       // supplier row -> name group (or trash)
    // years
    int32_t ymin = 0, ny = 1;
    int64_t dmin = 0;
    std::vector<uint16_t> ytab;      // date - dmin -> year - ymin (empty if range too large)
    // work counters
    std::atomic<int64_t> a_next{0}, a_done{0}, b_next{0}, b_done{0}, c_next{0};
    int64_t a_items = 0, a_part_items = 0, b_items = 0, c_items = 0;
    static constexpr int64_t PART_CHUNK = 2048;   // multiple of 64
    static constexpr int64_t SUPP_CHUNK = 16384;
    static constexpr int64_t PS_CHUNK = 16384;    // multiple of 64
};

static inline void set_psbit(Q& q, int64_t j) {
    q.psbits[j >> 6].fetch_or(uint64_t(1) << (j & 63), std::memory_order_relaxed);
}

// First occurrence of nd[0..m) (m >= 1) lying entirely inside [s, e), or nullptr.
static inline const char* find_sub(const char* s, const char* e, const char* nd, size_t m) {
#ifdef __AVX512BW__
    if (m >= 2) {
        const __m512i F = _mm512_set1_epi8(nd[0]), L = _mm512_set1_epi8(nd[m - 1]);
        while (s + (m - 1) + 64 <= e) {
            __m512i a = _mm512_loadu_si512((const void*)s), b = _mm512_loadu_si512((const void*)(s + m - 1));
            uint64_t k = _mm512_cmpeq_epi8_mask(a, F) & _mm512_cmpeq_epi8_mask(b, L);
            while (k) {
                const char* c = s + __builtin_ctzll(k);
                if (m <= 2 || std::memcmp(c + 1, nd + 1, m - 2) == 0) return c;
                k &= k - 1;
            }
            s += 64;
        }
    }
#endif
    if (s + m > e) return nullptr;
    return (const char*)memmem(s, (size_t)(e - s), nd, m);
}

// Rows [r0,r1) of a Str column whose value contains the needle -> callback(row).
template <class OffT, class F>
static void str_search(const char* bytes, const OffT* off, int64_t r0, int64_t r1, const std::string& nd, F&& hit) {
    const size_t m = nd.size();
    uint64_t pos = off[r0], end = off[r1];
    int64_t cur = r0;
    while (pos + m <= end) {
        const char* h = find_sub(bytes + pos, bytes + end, nd.data(), m);
        if (!h) break;
        uint64_t hp = (uint64_t)((const char*)h - bytes);
        // row r in [cur, r1) with off[r] <= hp < off[r+1]
        int64_t r = cur;
        int lin = 0;
        while (r + 1 <= r1 && (uint64_t)off[r + 1] <= hp && lin < 8) { r++; lin++; }
        if (lin == 8) r = (int64_t)(std::upper_bound(off + r, off + r1 + 1, (OffT)hp) - off) - 1;
        if (hp + m <= (uint64_t)off[r + 1]) hit(r);
        pos = off[r + 1];
        cur = r + 1;
    }
}

// Phase A item: part chunk -> mark parts (pbits) or directly their partsupp rows (fused)
static void part_chunk(Q& q, int64_t c) {
    int64_t r0 = c * Q::PART_CHUNK, r1 = std::min(q.nparts, r0 + Q::PART_CHUNK);
    int64_t cnt = 0;
    // fused: this chunk's partsupp rows are [pso[r0], pso[r1]) (contiguous); collect the bits locally and
    // publish them with plain stores for interior words, atomic OR for the two boundary words
    int64_t j0 = q.fused ? q.pso[r0] : 0, j1 = q.fused ? q.pso[r1] : 0;
    int64_t w0 = j0 >> 6, w1 = j1 >> 6;
    std::vector<uint64_t> lb(q.fused ? (size_t)(w1 - w0 + 1) : 0, 0);
    auto mark = [&](int64_t r) {
        if (q.fused) {
            for (int64_t j = q.pso[r]; j < q.pso[r + 1]; j++)
                if (q.ps_supp_valid || q.ps_supp[j] >= 0) { lb[(j >> 6) - w0] |= uint64_t(1) << (j & 63); cnt++; }
        } else {
            q.pbits[r >> 6] |= uint64_t(1) << (r & 63);   // chunk is 64-aligned: no sharing
        }
    };
    const Column& pn = *q.pname;
    if (q.needle.empty()) { for (int64_t r = r0; r < r1; r++) mark(r); }
    else if (pn.enc == adb::Enc::Str) {
        const char* b = (const char*)pn.values;
        if (pn.width == 4) str_search(b, (const uint32_t*)pn.offsets, r0, r1, q.needle, mark);
        else str_search(b, (const uint64_t*)pn.offsets, r0, r1, q.needle, mark);
    } else if (pn.enc == adb::Enc::Dict) {
        // evaluate once per dictionary entry would need sharing; dictionary is small, do it per chunk
        std::vector<uint8_t> ok = pn.dict_match([&](std::string_view s) { return s.find(q.needle) != std::string_view::npos; });
        for (int64_t r = r0; r < r1; r++) if (ok[(size_t)pn.get(r)]) mark(r);
    } else {
        for (int64_t r = r0; r < r1; r++) if (pn.str(r).find(q.needle) != std::string_view::npos) mark(r);
    }
    if (q.fused && cnt) {
        for (int64_t w = w0; w <= w1; w++) {
            uint64_t v = lb[w - w0];
            if (w == w0 || w == w1) { if (v) q.psbits[w].fetch_or(v, std::memory_order_relaxed); }
            else q.psbits[w].store(v, std::memory_order_relaxed);
        }
    }
    if (cnt) q.ps_matched.fetch_add(cnt, std::memory_order_relaxed);
}

static void supp_chunk(Q& q, int64_t c) {
    int64_t r0 = c * Q::SUPP_CHUNK, r1 = std::min(q.nsupp, r0 + Q::SUPP_CHUNK);
    for (int64_t r = r0; r < r1; r++) {
        int32_t n = q.s_nat[r];
        q.sgrp[r] = (n >= 0 && n < (int64_t)q.nat_grp.size()) ? q.nat_grp[n] : q.trash;
    }
}

// Phase B (generic path only): partsupp chunk -> psbits from pbits
static void ps_chunk(Q& q, int64_t c) {
    int64_t r0 = c * Q::PS_CHUNK, r1 = std::min(q.nps, r0 + Q::PS_CHUNK);
    int64_t cnt = 0;
    for (int64_t j = r0; j < r1; j++) {
        int32_t p = q.ps_part[j];
        if (p < 0 || (q.ps_supp[j] < 0)) continue;
        if ((q.pbits[p >> 6] >> (p & 63)) & 1) { q.psbits[j >> 6].fetch_or(uint64_t(1) << (j & 63), std::memory_order_relaxed); cnt++; }
    }
    if (cnt) q.ps_matched.fetch_add(cnt, std::memory_order_relaxed);
}

// ---------------- phase C: lineitem scan ----------------
struct LI {
    const Column *ep, *disc, *qty, *sc, *od;
    const int32_t* psr;       // l_partsupp_row
    const int32_t* orow;      // l_orderkey_row
    const Column* orow_col;
    int64_t n;
    bool psr_valid;           // every l_partsupp_row resolved
    bool od_sorted;
};

template <class ACC> struct Local {
    std::vector<ACC> sum;
    std::vector<int64_t> cnt;
};

// LSUP (chosen when many partsupp rows qualify): supplier of a lineitem from l_suppkey_row (sequential) instead of
// ps_suppkey_row[l_partsupp_row] (random) -- the same supplier because l_partsupp_row resolves (l_partkey, l_suppkey) --
// and ps_supplycost prefetched during the selection pass; otherwise both lookups are prefetched PD matches ahead.
template <class TE, class TD, class TQ, class TS, class TO, class ACC, bool CHECK, bool LSUP>
static void li_worker(Q& q, const LI& L, TE ep, TD dc, TQ qt, TS sc, TO od, Local<ACC>& loc) {
    const int32_t* lsu = q.l_supp;
    constexpr int64_t SUB = 2048;
    int32_t sel[SUB + 16];
    const uint64_t* bits = (const uint64_t*)q.psbits;
    const uint64_t nps = (uint64_t)q.nps;
    const int32_t* pss = q.ps_supp;
    const int32_t* sg = q.sgrp.data();
    ACC* sum = loc.sum.data();
    int64_t* cnt = loc.cnt.data();
    const int32_t ny = q.ny;
    const int64_t B = 16384;
    const bool ytab_ok = !q.ytab.empty();
    auto year_idx = [&](int64_t d) -> int32_t {
        if (ytab_ok) return (int32_t)q.ytab[(size_t)(d - q.dmin)];
        return (int32_t)(adb::year_of((int32_t)d) - q.ymin);
    };
    for (;;) {
        int64_t b = q.c_next.fetch_add(1, std::memory_order_relaxed);
        if (b >= q.c_items) break;
        int64_t r0 = b * B, r1 = std::min(L.n, r0 + B);
        // constant order year for the whole block?
        int32_t yconst = -1;
        if (L.od_sorted && L.orow_col->zone) {
            int64_t zmn = L.orow_col->zone_min(b), zmx = L.orow_col->zone_max(b);
            if (zmn >= 0) {
                int32_t y0 = year_idx(od[zmn]), y1 = year_idx(od[zmx]);
                if (y0 == y1) yconst = y0;
            }
        }
        for (int64_t s0 = r0; s0 < r1; s0 += SUB) {
            int64_t s1 = std::min(r1, s0 + SUB);
            int k = 0;
            const int32_t* pr = L.psr;
            for (int64_t i = s0; i < s1; i++) {
                uint32_t p = (uint32_t)pr[i];
                sel[k] = (int32_t)i;
                uint64_t ok;
                if (CHECK) ok = p < nps ? ((bits[p >> 6] >> (p & 63)) & 1) : 0;
                else ok = (bits[p >> 6] >> (p & 63)) & 1;
                k += (int)ok;
                if (LSUP) {
                    // dense: prefetch ps_supplycost of matching rows now (non-matching rows prefetch entry 0,
                    // an L1 hit); consumed by the loop below, up to SUB rows later
                    sc.prefetch(ok ? p : 0);
                }
            }
            constexpr int PD = 16;   // sparse: prefetch PD matches ahead in the loop below
            if (!LSUP) for (int t = k; t < k + PD; t++) sel[t] = sel[k > 0 ? k - 1 : 0];   // prefetch padding
            if (yconst >= 0) {
                for (int t = 0; t < k; t++) {
                    int64_t i = sel[t];
                    int64_t p = pr[i];
                    if (!LSUP) { sc.prefetch(pr[sel[t + PD]]); __builtin_prefetch(pss + pr[sel[t + PD]]); }
                    ACC amt = (ACC)ep[i] * (ACC)(100 - dc[i]) - (ACC)sc[p] * (ACC)qt[i];
                    int64_t g = (int64_t)sg[LSUP ? lsu[i] : pss[p]] * ny + yconst;
                    sum[g] += amt;
                    cnt[g]++;
                }
            } else {
                for (int t = 0; t < k; t++) {
                    int64_t i = sel[t];
                    int64_t o = L.orow[i];
                    if (o < 0) continue;   // order unresolved: inner join drops the row
                    int64_t p = pr[i];
                    ACC amt = (ACC)ep[i] * (ACC)(100 - dc[i]) - (ACC)sc[p] * (ACC)qt[i];
                    int64_t g = (int64_t)sg[LSUP ? lsu[i] : pss[p]] * ny + year_idx(od[o]);
                    sum[g] += amt;
                    cnt[g]++;
                }
            }
        }
    }
}

static void fmt_dec4(i128 v, std::string& out) {
    bool neg = v < 0;
    unsigned __int128 u = neg ? (unsigned __int128)(-(v + 1)) + 1 : (unsigned __int128)v;
    unsigned frac = (unsigned)(u % 10000);
    u /= 10000;
    char buf[64]; int n = 0;
    do { buf[n++] = char('0' + (int)(u % 10)); u /= 10; } while (u);
    if (neg) out.push_back('-');
    while (n) out.push_back(buf[--n]);
    out.push_back('.');
    char f[4];
    for (int i = 3; i >= 0; i--) { f[i] = char('0' + frac % 10); frac /= 10; }
    out.append(f, 4);
}

template <class ACC>
static int run(Q& q, const LI& L, bool fast, int64_t ngroups, const std::vector<std::string>& gname) {
    int T = q.nthreads;
    std::vector<Local<ACC>> locs(T);
    auto worker = [&](int tid) {
        // ---- phase A: part chunks + supplier chunks ----
        for (;;) {
            int64_t c = q.a_next.fetch_add(1, std::memory_order_relaxed);
            if (c >= q.a_items) break;
            if (c < q.a_part_items) part_chunk(q, c); else supp_chunk(q, c - q.a_part_items);
            q.a_done.fetch_add(1, std::memory_order_acq_rel);
        }
        Local<ACC>& loc = locs[tid];
        loc.sum.assign((size_t)ngroups, (ACC)0);
        loc.cnt.assign((size_t)ngroups, 0);
        spin_until(q.a_done, q.a_items);
        if (g_timing && tid == 0) std::fprintf(stderr, "phaseA done %.3f\n", now_ms() - g_t0);
        // ---- phase B (generic path only) ----
        if (q.b_items) {
            for (;;) {
                int64_t c = q.b_next.fetch_add(1, std::memory_order_relaxed);
                if (c >= q.b_items) break;
                ps_chunk(q, c);
                q.b_done.fetch_add(1, std::memory_order_acq_rel);
            }
            spin_until(q.b_done, q.b_items);
        }
        // ---- phase C ----
        bool lsup = q.l_supp && (double)q.ps_matched.load() > q.lsup_frac * (double)q.nps;
        if (fast) pathlog::emit(lsup ? "plan.supplier_via_l_suppkey_row" : "plan.supplier_via_partsupp", "fast");
        if (g_timing && tid == 0) std::fprintf(stderr, "matched ps %lld of %lld lsup=%d\n", (long long)q.ps_matched.load(), (long long)q.nps, (int)lsup);
        if (fast) {
            Arr<int32_t> ep{L.ep->data<int32_t>()}, sc{L.sc->data<int32_t>()};
            Arr<int8_t> dc{L.disc->data<int8_t>()};
            Arr<int16_t> qt{L.qty->data<int16_t>()}, od{L.od->data<int16_t>()};
            if (lsup) li_worker<decltype(ep), decltype(dc), decltype(qt), decltype(sc), decltype(od), ACC, false, true>(q, L, ep, dc, qt, sc, od, loc);
            else li_worker<decltype(ep), decltype(dc), decltype(qt), decltype(sc), decltype(od), ACC, false, false>(q, L, ep, dc, qt, sc, od, loc);
        } else
            li_worker<Gen, Gen, Gen, Gen, Gen, ACC, true, false>(q, L, Gen{L.ep}, Gen{L.disc}, Gen{L.qty}, Gen{L.sc}, Gen{L.od}, loc);
    };
    g_work = worker;
    g_go.store(1, std::memory_order_release);
    if (g_T > 1) g_c1 = std::thread(node_entry, 1);
    if (g_T > 2) g_c2 = std::thread(node_entry, 2);
    worker(0);
    if (g_c1.joinable()) g_c1.join();
    if (g_c2.joinable()) g_c2.join();
    if (g_timing) std::fprintf(stderr, "joined %.3f\n", now_ms() - g_t0);

    // merge
    std::vector<i128> tot((size_t)ngroups, 0);
    std::vector<int64_t> cnt((size_t)ngroups, 0);
    for (auto& l : locs)
        for (int64_t g = 0; g < ngroups; g++) { tot[g] += (i128)l.sum[g]; cnt[g] += l.cnt[g]; }
    std::string out;
    int64_t ngrp_named = (int64_t)gname.size();
    for (int64_t ng = 0; ng < ngrp_named; ng++)
        for (int32_t y = q.ny - 1; y >= 0; y--) {
            int64_t g = ng * q.ny + y;
            if (!cnt[g]) continue;
            out.append(gname[ng]);
            out.push_back('|');
            out.append(std::to_string((long long)(q.ymin + y)));
            out.push_back('|');
            fmt_dec4(tot[g], out);
            out.push_back('\n');
        }
    fwrite(out.data(), 1, out.size(), stdout);
    fflush(stdout);
    if (g_timing) std::fprintf(stderr, "printed %.3f\n", now_ms() - g_t0);
    _exit(0);   // skip destructors / munmap of the store mappings (TLB shootdowns); nothing else to flush
    return 0;
}

int main(int argc, char** argv) {
    if (argc != 4) { std::fprintf(stderr, "usage: %s <store_dir> <num_threads> <substring>\n", argv[0]); return 2; }
    Q q;
    q.nthreads = std::max(1, atoi(argv[2]));
    g_T = q.nthreads;
    // (starting the threads here, overlapped with setup, was measured ~0.2 ms slower: stack mmaps contend
    //  with the store's mmaps; threads are started after setup instead)
    q.needle = argv[3];
    const bool force_generic = getenv("Q09_FORCE_GENERIC") != nullptr;   // testing only
    g_timing = getenv("Q09_TIMING") != nullptr;
    g_t0 = now_ms();

    adb::Store st(argv[1], std::vector<std::string>{"part/p_name", "part/ps_offsets", "partsupp/ps_partkey_row",
        "partsupp/ps_suppkey_row", "partsupp/ps_supplycost", "supplier/s_nationkey_row", "nation/n_name", "orders/o_orderdate",
        "lineitem/l_extendedprice", "lineitem/l_discount", "lineitem/l_quantity", "lineitem/l_partsupp_row", "lineitem/l_orderkey_row", "lineitem/l_suppkey_row"});
    const Table& P = st.table("part");
    const Table& PS = st.table("partsupp");
    const Table& S = st.table("supplier");
    const Table& N = st.table("nation");
    const Table& O = st.table("orders");
    const Table& LT = st.table("lineitem");

    // PK uniqueness makes every rowid join produce at most one partner (DATA.md guarantees it; the loader verifies it)
    for (const Table* t : {&P, &PS, &S, &N, &O})
        if (!PL_REQUIRE(("pk_unique." + t->name).c_str(), t->fact_true("pk_unique"))) violated("pk_unique fact missing/false on a joined table");

    // ---- part ----
    q.pname = &P.col("p_name");
    if (!q.needle.empty()) PL_DECIDE("enc.p_name", q.pname->enc == adb::Enc::Str || q.pname->enc == adb::Enc::Dict);
    q.nparts = P.rows;
    // ---- partsupp ----
    q.nps = PS.rows;
    const Column& psp = PS.col("ps_partkey_row");
    const Column& pssu = PS.col("ps_suppkey_row");
    if (psp.width != 4 || pssu.width != 4) PL_REFUSE("format.rowid_int32"), violated("rowid column width != 4");
    q.ps_part = psp.data<int32_t>();
    q.ps_supp = pssu.data<int32_t>();
    q.ps_supp_valid = PS.fact_true("fk_valid.ps_suppkey");
    q.ps_part_valid = PS.fact_true("fk_valid.ps_partkey");
    q.fused = !force_generic && P.fact_true("ps_offsets") && P.has("ps_offsets") && P.col("ps_offsets").width == 4 &&
              P.col("ps_offsets").n == P.rows + 1;
    if (q.fused) q.pso = P.col("ps_offsets").data<int32_t>();
    if (PL_DECIDE("ps_offsets", q.fused)) PL_DECIDE("fk_valid.ps_suppkey", q.ps_supp_valid);
    q.psbits_words = (q.nps + 63) / 64 + 1;
    q.psbits = new std::atomic<uint64_t>[(size_t)q.psbits_words];
    std::memset((void*)q.psbits, 0, sizeof(uint64_t) * (size_t)q.psbits_words);
    if (!q.fused) q.pbits.assign((size_t)((q.nparts + 63) / 64 + 1), 0);

    // ---- nation name groups (ORDER BY nation = n_name, byte order; equal names form one group) ----
    const Column& nname = N.col("n_name");
    std::vector<std::string> names((size_t)N.rows);
    for (int64_t r = 0; r < N.rows; r++) names[r] = std::string(nname.str(r));
    std::vector<std::string> gname = names;
    std::sort(gname.begin(), gname.end());
    gname.erase(std::unique(gname.begin(), gname.end()), gname.end());
    q.nat_grp.resize((size_t)N.rows);
    for (int64_t r = 0; r < N.rows; r++)
        q.nat_grp[r] = (int32_t)(std::lower_bound(gname.begin(), gname.end(), names[r]) - gname.begin());
    q.trash = (int32_t)gname.size();
    // ---- supplier ----
    q.nsupp = S.rows;
    const Column& snr = S.col("s_nationkey_row");
    if (snr.width != 4) PL_REFUSE("format.rowid_int32"), violated("rowid column width != 4");
    q.s_nat = snr.data<int32_t>();
    q.sgrp.resize((size_t)std::max<int64_t>(q.nsupp, 1));

    // ---- orders: year range of o_orderdate ----
    const Column& od = O.col("o_orderdate");
    if (O.rows > 0) {
        q.dmin = od.min;
        q.ymin = adb::year_of((int32_t)od.min);
        int32_t ymax = adb::year_of((int32_t)od.max);
        q.ny = ymax - q.ymin + 1;
        int64_t range = od.max - od.min + 1;
        PL_DECIDE("minmax.o_orderdate", range <= (int64_t)1 << 20);
        if (range <= (int64_t)1 << 20) {
            q.ytab.resize((size_t)range);
            int64_t d = od.min;
            for (int32_t y = q.ymin; y <= ymax && d <= od.max; y++) {
                int64_t next = adb::days_from_civil(y + 1, 1, 1);
                for (; d < next && d <= od.max; d++) q.ytab[(size_t)(d - od.min)] = (uint16_t)(y - q.ymin);
            }
        }
    }
    int64_t ngroups = (int64_t)(gname.size() + 1) * q.ny;
    if (!PL_REQUIRE("minmax.group_domain", !(ngroups > ((int64_t)1 << 22)))) violated("nation-name x year group domain too large for array aggregation");

    // ---- lineitem ----
    LI L;
    L.ep = &LT.col("l_extendedprice");
    L.disc = &LT.col("l_discount");
    L.qty = &LT.col("l_quantity");
    L.sc = &PS.col("ps_supplycost");
    L.od = &od;
    const Column& lpsr = LT.col("l_partsupp_row");
    const Column& lor = LT.col("l_orderkey_row");
    if (lpsr.width != 4 || lor.width != 4) PL_REFUSE("format.rowid_int32"), violated("rowid column width != 4");
    L.psr = lpsr.data<int32_t>();
    if (LT.fact_true("fk_valid.l_suppkey") && LT.col("l_suppkey_row").width == 4 && LT.col("l_suppkey_row").n == LT.rows)
        q.l_supp = LT.col("l_suppkey_row").data<int32_t>();
    if (getenv("Q09_LSUP_FRAC")) q.lsup_frac = atof(getenv("Q09_LSUP_FRAC"));
    L.orow = lor.data<int32_t>();
    L.orow_col = &lor;
    L.n = LT.rows;
    L.psr_valid = LT.fact_true("fk_valid.l_partkey,l_suppkey");
    L.od_sorted = od.sorted;

    // value bounds -> overflow-free accumulator type
    auto mabs = [](const Column& c) -> long double { return std::max(std::fabs((long double)c.min), std::fabs((long double)c.max)); };
    long double per_row = mabs(*L.ep) * std::max(std::fabs(100.0L - L.disc->min), std::fabs(100.0L - L.disc->max)) +
                          mabs(*L.sc) * mabs(*L.qty);
    bool acc64 = per_row * (long double)std::max<int64_t>(L.n, 1) < 9.0e18L;
    bool fast = !force_generic && acc64 && L.psr_valid && L.ep->enc == adb::Enc::Int && L.ep->width == 4 &&
                L.disc->enc == adb::Enc::Int && L.disc->width == 1 && L.qty->enc == adb::Enc::Int && L.qty->width == 2 &&
                L.sc->enc == adb::Enc::Int && L.sc->width == 4 && od.enc == adb::Enc::Int && od.width == 2;
    PL_DECIDE("fk_valid.l_partkey,l_suppkey", L.psr_valid);
    PL_DECIDE("minmax.arith_bound", acc64);
    PL_DECIDE("col_widths", L.ep->enc == adb::Enc::Int && L.ep->width == 4 && L.disc->enc == adb::Enc::Int && L.disc->width == 1 &&
              L.qty->enc == adb::Enc::Int && L.qty->width == 2 && L.sc->enc == adb::Enc::Int && L.sc->width == 4 &&
              od.enc == adb::Enc::Int && od.width == 2);
    if (fast) PL_DECIDE("fk_valid.l_suppkey", q.l_supp != nullptr);

    // work items
    q.a_part_items = (q.nparts + Q::PART_CHUNK - 1) / Q::PART_CHUNK;
    q.a_items = q.a_part_items + (q.nsupp + Q::SUPP_CHUNK - 1) / Q::SUPP_CHUNK;
    q.b_items = q.fused ? 0 : (q.nps + Q::PS_CHUNK - 1) / Q::PS_CHUNK;
    q.c_items = (L.n + 16383) / 16384;
    if (LT.block_rows != 16384 && L.od_sorted) L.od_sorted = false;   // zone blocks must match our morsels
    if (PL_DECIDE("sorted.o_orderdate", od.sorted)) PL_DECIDE("zone.l_orderkey_row", L.od_sorted && lor.zone != nullptr);

    if (g_timing) std::fprintf(stderr, "setup done %.3f fast=%d fused=%d\n", now_ms() - g_t0, (int)fast, (int)q.fused);
    if (getenv("Q09_NO_YCONST")) L.od_sorted = false;    // testing only: per-row order-year path
    if (getenv("Q09_FORCE_I128")) { fast = false; acc64 = false; }   // testing only
    if (fast) return run<int64_t>(q, L, true, ngroups, gname);
    if (acc64) return run<int64_t>(q, L, false, ngroups, gname);
    return run<i128>(q, L, false, ngroups, gname);
}
