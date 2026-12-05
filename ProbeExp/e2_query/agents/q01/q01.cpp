// q01.cpp -- TPC-H Q1 on an AgentDB store (see REPORT.md).
//   ./q01 <store_dir> <num_threads>
//
// SELECT l_returnflag, l_linestatus, sum(qty), sum(price), sum(price*(1-disc)), sum(price*(1-disc)*(1+tax)),
//        avg(qty), avg(price), avg(disc), count(*) FROM lineitem WHERE l_shipdate <= DATE '1998-09-02'
// GROUP BY 1,2 ORDER BY 1,2
//
// Plan: one scan of 7 lineitem columns in 16384-row blocks (zone map of l_shipdate decides skip / all rows /
// per-row test). Decimals are exact integers in hundredths; sums are exact (int64 per block, int128 totals).
#include "store.h"   // local extended copy of the published store.h (maps only the wanted columns)

#include <algorithm>
#include <atomic>
#include <cinttypes>
#include <cstring>
#include <mutex>
#include <string>
#include <vector>

#include <pthread.h>
#include <sys/mman.h>

#if defined(__AVX512F__) && defined(__AVX512BW__) && defined(__BMI2__)
#include <immintrin.h>
#define HAVE_AVX512 1
#endif

using i128 = __int128;

[[noreturn]] static void violated(const char* what) {
    std::fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    std::fflush(stderr);
    std::_Exit(3);
}

// Aggregate fields per group.
enum { F_CNT = 0, F_QTY, F_EP, F_DISC, F_DP, F_CH, NF };
static constexpr int SLOT = 8;   // int64 stride per slot in the dense accumulators

struct Ctx {
    int64_t n = 0, nblocks = 0, B = 0;
    int64_t cutoff = 0;
    const adb::Column *sd, *q, *ep, *di, *tx, *rf, *ls;
    const int64_t* zone = nullptr;   // l_shipdate zone map (null -> test every row)
    const int64_t *zrf = nullptr, *zls = nullptr;   // zone maps of l_returnflag / l_linestatus (null -> unused)
    uint16_t lrf[256], lls[256];     // group slot = lrf[returnflag byte] + lls[linestatus byte]
    int nslots = 0;                  // incl. "invalid" slots; dense arrays have one more (discard) slot
    int64_t flush_every = 1;         // dense int64 path: blocks between flushes to int128; 0 = int128 per row
    bool native = false;             // widths are date i16, qty i16, price i32, disc i8, tax i8
    bool prefetch = false;           // software prefetch in the AVX-512 kernel (few threads only)
    std::mutex mu;                   // guards gtot
    std::vector<i128> gtot;          // global int128 totals [nslots+1][NF]
    int slot_of(int32_t key) const { return lrf[(key >> 8) & 255] + lls[key & 255]; }
};

// ---------------------------------------------------------------------------------------------
// Dense scalar kernels (generic fallback). Rows failing the date predicate go to the discard slot.
template <bool FILTER, class TD, class TQ, class TE, class TI, class TT>
static inline void kern64(int64_t n, const TD* __restrict sd, const TQ* __restrict q, const TE* __restrict ep,
                          const TI* __restrict di, const TT* __restrict tx, const uint8_t* __restrict rf,
                          const uint8_t* __restrict ls, int64_t cutoff, const uint16_t* lrf, const uint16_t* lls,
                          int discard, int64_t* __restrict acc) {
    for (int64_t i = 0; i < n; i++) {
        int g = lrf[rf[i]] + lls[ls[i]];
        if (FILTER) g = ((int64_t)sd[i] <= cutoff) ? g : discard;
        int64_t e = (int64_t)ep[i];
        int64_t d = (int64_t)di[i];
        int64_t dp = e * (100 - d);
        int64_t ch = dp * (100 + (int64_t)tx[i]);
        int64_t* a = acc + (size_t)g * SLOT;
        a[F_CNT] += 1;
        a[F_QTY] += (int64_t)q[i];
        a[F_EP] += e;
        a[F_DISC] += d;
        a[F_DP] += dp;
        a[F_CH] += ch;
    }
}

// int128 per-row kernel with overflow detection (only for value widths where int64 sums could overflow).
static void kern128(int64_t n, const int64_t* sd, const int64_t* q, const int64_t* ep, const int64_t* di,
                    const int64_t* tx, const uint8_t* rf, const uint8_t* ls, int64_t cutoff, const uint16_t* lrf,
                    const uint16_t* lls, i128* acc) {
    for (int64_t i = 0; i < n; i++) {
        if (!(sd[i] <= cutoff)) continue;
        int g = lrf[rf[i]] + lls[ls[i]];
        i128 e = ep[i], d = di[i], dp, ch, f1 = (i128)100 - d, f2 = (i128)100 + tx[i];
        if (__builtin_mul_overflow(e, f1, &dp) || __builtin_mul_overflow(dp, f2, &ch)) violated("sum_charge term exceeds 128 bits");
        i128* a = acc + (size_t)g * NF;
        bool o = false;
        o |= __builtin_add_overflow(a[F_CNT], (i128)1, &a[F_CNT]);
        o |= __builtin_add_overflow(a[F_QTY], (i128)q[i], &a[F_QTY]);
        o |= __builtin_add_overflow(a[F_EP], e, &a[F_EP]);
        o |= __builtin_add_overflow(a[F_DISC], d, &a[F_DISC]);
        o |= __builtin_add_overflow(a[F_DP], dp, &a[F_DP]);
        o |= __builtin_add_overflow(a[F_CH], ch, &a[F_CH]);
        if (o) violated("aggregate exceeds 128 bits");
    }
}

static inline void flush(int nslots, int64_t* acc, i128* tot) {
    for (int s = 0; s < nslots; s++) {
        int64_t* a = acc + (size_t)s * SLOT;
        if (a[F_CNT] == 0) continue;
        for (int f = 0; f < NF; f++) { tot[(size_t)s * NF + f] += a[f]; a[f] = 0; }
    }
}

// Block kind from the zone map: 0 = skip, 1 = all rows qualify, 2 = test each row.
static inline int block_kind(const Ctx& c, int64_t b) {
    if (!c.zone) return 2;
    int64_t zmin = c.zone[2 * b], zmax = c.zone[2 * b + 1];
    if (zmin > c.cutoff) return 0;
    if (zmax <= c.cutoff) return 1;
    return 2;
}

// ---------------------------------------------------------------------------------------------
// Work distribution: every thread owns a contiguous range of blocks and consumes it front to back; when it is
// exhausted the thread steals blocks from the other ranges (fetch_add on their cursor).
struct alignas(64) Cursor { std::atomic<int64_t> pos{0}; int64_t end = 0; };
struct Dispenser {
    std::vector<Cursor> cur;
    Dispenser(int nt, int64_t nblocks) : cur(nt) {
        for (int t = 0; t < nt; t++) { cur[t].pos = nblocks * t / nt; cur[t].end = nblocks * (t + 1) / nt; }
    }
    int64_t next(int t, int& v) {   // v: index (relative to t) of the range being consumed
        int nt = (int)cur.size();
        for (; v < nt; v++) {
            Cursor& c = cur[(t + v) % nt];
            if (c.pos.load(std::memory_order_relaxed) >= c.end) continue;
            int64_t b = c.pos.fetch_add(1, std::memory_order_relaxed);
            if (b < c.end) return b;
        }
        return -1;
    }
};

// ---------------------------------------------------------------------------------------------
// Small per-thread group table (lives on the worker's stack: no allocation in worker threads).
struct KeyTab {
    static constexpr int CAP = 16;
    int n = 0;
    int32_t key[CAP];
    i128 s[CAP][NF];
    void add(Ctx& c, int32_t k, int64_t cnt, int64_t q, int64_t ep, int64_t d, int64_t dp, int64_t ch) {
        int i = 0;
        while (i < n && key[i] != k) i++;
        i128* a;
        std::unique_lock<std::mutex> lk;
        if (i == n) {
            if (n == CAP) { lk = std::unique_lock<std::mutex>(c.mu); a = &c.gtot[(size_t)c.slot_of(k) * NF]; }
            else { key[n] = k; a = s[n]; for (int f = 0; f < NF; f++) a[f] = 0; n++; }
        } else a = s[i];
        a[F_CNT] += cnt; a[F_QTY] += q; a[F_EP] += ep; a[F_DISC] += d; a[F_DP] += dp; a[F_CH] += ch;
    }
    void merge(Ctx& c) {
        std::lock_guard<std::mutex> lk(c.mu);
        for (int i = 0; i < n; i++) {
            i128* a = &c.gtot[(size_t)c.slot_of(key[i]) * NF];
            for (int f = 0; f < NF; f++) a[f] += s[i][f];
        }
    }
};

#ifdef HAVE_AVX512
// ---------------------------------------------------------------------------------------------
// AVX-512 block kernel for the native widths. The block is processed in passes over its qualifying rows; a
// pass keeps all sums in registers. Group key = returnflag<<8 | linestatus.
//  * first pass (TOT): sums of key k0 (key of the first qualifying row) AND sums of all qualifying rows, plus
//    min and max of the other keys. If min == max there is exactly one other key: its sums = total - k0 sums.
//  * otherwise one more pass per remaining key, ascending (each pass also finds the next key > cur, != k0).
struct PassOut { int64_t cnt, q, ep, d, dp, ch; int32_t next, last; };

static inline int64_t hsum32(__m512i v) {
    return _mm512_reduce_add_epi64(_mm512_cvtepi32_epi64(_mm512_castsi512_si256(v))) +
           _mm512_reduce_add_epi64(_mm512_cvtepi32_epi64(_mm512_extracti64x4_epi64(v, 1)));
}

// RC / LC: returnflag / linestatus is constant in this block (zone min == max): the column is not read and
// its value is taken from rconst / lconst.
template <bool FILTER, bool RC, bool LC, bool TOT>
static inline void pass512(int64_t m16, const int16_t* __restrict sd, const int16_t* __restrict q,
                           const int32_t* __restrict ep, const int8_t* __restrict di, const int8_t* __restrict tx,
                           const uint8_t* __restrict rf, const uint8_t* __restrict ls, int32_t rconst, int32_t lconst,
                           int32_t cutoff, int32_t cur, int32_t lo, int32_t k0, PassOut& o, PassOut& ot, bool pf) {
    const __m512i vcur = _mm512_set1_epi32(cur), vlo = _mm512_set1_epi32(lo), vk0 = _mm512_set1_epi32(k0);
    const __m512i vcut = _mm512_set1_epi32(cutoff), v100 = _mm512_set1_epi32(100);
    __m512i aq = _mm512_setzero_si512(), ad = aq, aee = aq, aeo = aq, adpe = aq, adpo = aq, ache = aq, acho = aq;
    __m512i tq = aq, td = aq, tee = aq, teo = aq, tdpe = aq, tdpo = aq, tche = aq, tcho = aq;
    __m512i vnext = _mm512_set1_epi32(INT32_MAX), vlast = _mm512_set1_epi32(INT32_MIN);
    int64_t cnt = 0, tcnt = 0;
    for (int64_t i = 0; i < m16; i += 16) {
        if ((TOT || (RC && LC)) && pf) {   // first pass over the block: software prefetch PF rows ahead
            constexpr int64_t PF = 2048;    // (prefetches beyond the mapping are harmless: they never fault)
            _mm_prefetch((const char*)(ep + i + PF), _MM_HINT_T0);
            if ((i & 31) == 0) _mm_prefetch((const char*)(q + i + PF), _MM_HINT_T0);
            if ((i & 63) == 0) {
                _mm_prefetch((const char*)(di + i + PF), _MM_HINT_T0); _mm_prefetch((const char*)(tx + i + PF), _MM_HINT_T0);
                if (!RC) _mm_prefetch((const char*)(rf + i + PF), _MM_HINT_T0);
                if (!LC) _mm_prefetch((const char*)(ls + i + PF), _MM_HINT_T0);
            }
        }
        __mmask16 valid = 0xFFFF;
        if (FILTER) valid = _mm512_cmple_epi32_mask(_mm512_cvtepi16_epi32(_mm256_loadu_si256((const __m256i*)(sd + i))), vcut);
        __mmask16 mk = valid;   // RC && LC: every valid row has key == cur (== k0) and there is no next key
        if (!(RC && LC)) {
            __m512i r = RC ? _mm512_set1_epi32(rconst << 8) : _mm512_slli_epi32(_mm512_cvtepu8_epi32(_mm_loadu_si128((const __m128i*)(rf + i))), 8);
            __m512i l = LC ? _mm512_set1_epi32(lconst) : _mm512_cvtepu8_epi32(_mm_loadu_si128((const __m128i*)(ls + i)));
            __m512i key = _mm512_or_si512(r, l);
            mk = _mm512_mask_cmpeq_epi32_mask(valid, key, vcur);
            __mmask16 nx = _mm512_mask_cmpneq_epi32_mask(valid, key, vk0);
            if (!TOT) nx = _mm512_mask_cmpgt_epi32_mask(nx, key, vlo);   // TOT: lo == -1, every key > lo
            vnext = _mm512_mask_min_epi32(vnext, nx, vnext, key);
            if (TOT) vlast = _mm512_mask_max_epi32(vlast, nx, vlast, key);
            if (!TOT && mk == 0) continue;
        }
        __m512i qv = _mm512_cvtepi16_epi32(_mm256_loadu_si256((const __m256i*)(q + i)));
        __m512i dv = _mm512_cvtepi8_epi32(_mm_loadu_si128((const __m128i*)(di + i)));
        __m512i tv = _mm512_cvtepi8_epi32(_mm_loadu_si128((const __m128i*)(tx + i)));
        __m512i ev = _mm512_loadu_si512((const void*)(ep + i));
        __m512i f1 = _mm512_sub_epi32(v100, dv);                              // 100 - disc
        __m512i f = _mm512_mullo_epi32(f1, _mm512_add_epi32(v100, tv));       // (100-disc)*(100+tax), |f| < 2^16
        __m512i eo = _mm512_srli_epi64(ev, 32);
        __m512i e_ev = _mm512_srai_epi64(_mm512_slli_epi64(ev, 32), 32), e_od = _mm512_srai_epi64(ev, 32);
        __m512i dp_ev = _mm512_mul_epi32(ev, f1), dp_od = _mm512_mul_epi32(eo, _mm512_srli_epi64(f1, 32));
        __m512i ch_ev = _mm512_mul_epi32(ev, f), ch_od = _mm512_mul_epi32(eo, _mm512_srli_epi64(f, 32));
        if (TOT) {
            if (FILTER) {
                __mmask8 ve = (__mmask8)_pext_u32(valid, 0x5555u), vo = (__mmask8)_pext_u32(valid, 0xAAAAu);
                tq = _mm512_mask_add_epi32(tq, valid, tq, qv);
                td = _mm512_mask_add_epi32(td, valid, td, dv);
                tee = _mm512_mask_add_epi64(tee, ve, tee, e_ev);   teo = _mm512_mask_add_epi64(teo, vo, teo, e_od);
                tdpe = _mm512_mask_add_epi64(tdpe, ve, tdpe, dp_ev); tdpo = _mm512_mask_add_epi64(tdpo, vo, tdpo, dp_od);
                tche = _mm512_mask_add_epi64(tche, ve, tche, ch_ev); tcho = _mm512_mask_add_epi64(tcho, vo, tcho, ch_od);
                tcnt += _mm_popcnt_u32(valid);
            } else {
                tq = _mm512_add_epi32(tq, qv); td = _mm512_add_epi32(td, dv);
                tee = _mm512_add_epi64(tee, e_ev); teo = _mm512_add_epi64(teo, e_od);
                tdpe = _mm512_add_epi64(tdpe, dp_ev); tdpo = _mm512_add_epi64(tdpo, dp_od);
                tche = _mm512_add_epi64(tche, ch_ev); tcho = _mm512_add_epi64(tcho, ch_od);
                tcnt += 16;
            }
        }
        __mmask8 me = (__mmask8)_pext_u32(mk, 0x5555u), mo = (__mmask8)_pext_u32(mk, 0xAAAAu);
        aq = _mm512_mask_add_epi32(aq, mk, aq, qv);
        ad = _mm512_mask_add_epi32(ad, mk, ad, dv);
        aee = _mm512_mask_add_epi64(aee, me, aee, e_ev);     aeo = _mm512_mask_add_epi64(aeo, mo, aeo, e_od);
        adpe = _mm512_mask_add_epi64(adpe, me, adpe, dp_ev); adpo = _mm512_mask_add_epi64(adpo, mo, adpo, dp_od);
        ache = _mm512_mask_add_epi64(ache, me, ache, ch_ev); acho = _mm512_mask_add_epi64(acho, mo, acho, ch_od);
        cnt += _mm_popcnt_u32(mk);
    }
    o.cnt = cnt;
    o.q = hsum32(aq);
    o.d = hsum32(ad);
    o.ep = _mm512_reduce_add_epi64(aee) + _mm512_reduce_add_epi64(aeo);
    o.dp = _mm512_reduce_add_epi64(adpe) + _mm512_reduce_add_epi64(adpo);
    o.ch = _mm512_reduce_add_epi64(ache) + _mm512_reduce_add_epi64(acho);
    o.next = _mm512_reduce_min_epi32(vnext);
    o.last = _mm512_reduce_max_epi32(vlast);
    if (TOT) {
        ot.cnt = tcnt;
        ot.q = hsum32(tq);
        ot.d = hsum32(td);
        ot.ep = _mm512_reduce_add_epi64(tee) + _mm512_reduce_add_epi64(teo);
        ot.dp = _mm512_reduce_add_epi64(tdpe) + _mm512_reduce_add_epi64(tdpo);
        ot.ch = _mm512_reduce_add_epi64(tche) + _mm512_reduce_add_epi64(tcho);
    }
}

// Whole block [0,m): vector passes over the first m16 rows, scalar tail.
// int64 per-block sums cannot overflow: |row term| <= 2^31 * 228 * 228 < 2^47 and m <= 65536 (checked by caller).
template <bool FILTER, bool RC, bool LC>
static void block512(Ctx& c, KeyTab& kt, int64_t m, const int16_t* sd, const int16_t* q, const int32_t* ep,
                     const int8_t* di, const int8_t* tx, const uint8_t* rf, const uint8_t* ls, int32_t rconst,
                     int32_t lconst) {
    const int32_t cutoff = (int32_t)c.cutoff;
    auto keyat = [&](int64_t i) -> int32_t { return ((RC ? rconst : (int32_t)rf[i]) << 8) | (LC ? lconst : (int32_t)ls[i]); };
    int64_t m16 = m & ~(int64_t)15;
    int64_t j = 0;
    if (FILTER) while (j < m16 && !((int32_t)sd[j] <= cutoff)) j++;
    if (j < m16) {
        PassOut o, ot;
        int32_t k0 = keyat(j);
        if (RC && LC) {   // single key
            pass512<FILTER, RC, LC, false>(m16, sd, q, ep, di, tx, rf, ls, rconst, lconst, cutoff, k0, -1, k0, o, ot, c.prefetch);
            kt.add(c, k0, o.cnt, o.q, o.ep, o.d, o.dp, o.ch);
        } else {
            pass512<FILTER, RC, LC, true>(m16, sd, q, ep, di, tx, rf, ls, rconst, lconst, cutoff, k0, -1, k0, o, ot, c.prefetch);
            kt.add(c, k0, o.cnt, o.q, o.ep, o.d, o.dp, o.ch);
            if (o.next != INT32_MAX && o.next == o.last) {   // exactly one other key: total - k0
                kt.add(c, o.next, ot.cnt - o.cnt, ot.q - o.q, ot.ep - o.ep, ot.d - o.d, ot.dp - o.dp, ot.ch - o.ch);
            } else {
                int32_t cur = o.next;
                while (cur != INT32_MAX) {
                    pass512<FILTER, RC, LC, false>(m16, sd, q, ep, di, tx, rf, ls, rconst, lconst, cutoff, cur, cur, k0, o, ot, false);
                    kt.add(c, cur, o.cnt, o.q, o.ep, o.d, o.dp, o.ch);
                    cur = o.next;
                }
            }
        }
    }
    for (int64_t i = m16; i < m; i++) {
        if (!((int32_t)sd[i] <= cutoff)) continue;
        int64_t e = ep[i], d = di[i], dp = e * (100 - d);
        kt.add(c, keyat(i), 1, q[i], e, d, dp, dp * (100 + (int64_t)tx[i]));
    }
}

template <bool FILTER>
static inline void block512d(Ctx& c, KeyTab& kt, int64_t b, int64_t m, const int16_t* sd, const int16_t* q,
                             const int32_t* ep, const int8_t* di, const int8_t* tx, const uint8_t* rf, const uint8_t* ls) {
    // zone maps are exact per-block min/max (CATALOG §4): min == max <=> the column is constant in the block
    bool rc = c.zrf && c.zrf[2 * b] == c.zrf[2 * b + 1];
    bool lc = c.zls && c.zls[2 * b] == c.zls[2 * b + 1];
    int32_t rv = rc ? (int32_t)c.zrf[2 * b] : 0, lv = lc ? (int32_t)c.zls[2 * b] : 0;
    if (rc && lc)  block512<FILTER, true, true  >(c, kt, m, sd, q, ep, di, tx, rf, ls, rv, lv);
    else if (rc)   block512<FILTER, true, false >(c, kt, m, sd, q, ep, di, tx, rf, ls, rv, lv);
    else if (lc)   block512<FILTER, false, true >(c, kt, m, sd, q, ep, di, tx, rf, ls, rv, lv);
    else           block512<FILTER, false, false>(c, kt, m, sd, q, ep, di, tx, rf, ls, rv, lv);
}

static void worker_avx(Ctx& c, Dispenser& disp, int t) {
    KeyTab kt;
    const int16_t* sd = c.sd->data<int16_t>();
    const int16_t* q = c.q->data<int16_t>();
    const int32_t* ep = c.ep->data<int32_t>();
    const int8_t* di = c.di->data<int8_t>();
    const int8_t* tx = c.tx->data<int8_t>();
    const uint8_t* rf = (const uint8_t*)c.rf->values;
    const uint8_t* ls = (const uint8_t*)c.ls->values;
    int v = 0;
    for (int64_t b; (b = disp.next(t, v)) >= 0;) {
        int k = block_kind(c, b);
        if (k == 0) continue;
        int64_t s = b * c.B, m = std::min(c.B, c.n - s);
        if (k == 1) block512d<false>(c, kt, b, m, sd + s, q + s, ep + s, di + s, tx + s, rf + s, ls + s);
        else        block512d<true >(c, kt, b, m, sd + s, q + s, ep + s, di + s, tx + s, rf + s, ls + s);
    }
    kt.merge(c);
}
#endif

// ---------------------------------------------------------------------------------------------
// Dense fallback (no AVX-512, or non-native widths). Per-thread memory is allocated by the main thread.
struct Scratch {
    std::vector<int64_t> acc;                       // int64 slot accumulators
    std::vector<int64_t> bsd, bq, bep, bdi, btx;    // decode buffers (non-native widths)
    std::vector<i128> tot;                          // int128 totals per slot
};

static void worker_dense(Ctx& c, Dispenser& disp, int t, Scratch& sc) {
    int64_t* acc = sc.acc.data();
    i128* tot = sc.tot.data();
    const uint8_t* rf = (const uint8_t*)c.rf->values;
    const uint8_t* ls = (const uint8_t*)c.ls->values;
    int64_t since = 0;
    int v = 0;
    for (int64_t b; (b = disp.next(t, v)) >= 0;) {
        int k = block_kind(c, b);
        if (k == 0) continue;
        int64_t s = b * c.B, m = std::min(c.B, c.n - s);
        if (c.flush_every > 0 && since >= c.flush_every) { flush(c.nslots, acc, tot); since = 0; }
        if (c.native) {
            const int16_t* sd = c.sd->data<int16_t>() + s;
            const int16_t* q = c.q->data<int16_t>() + s;
            const int32_t* ep = c.ep->data<int32_t>() + s;
            const int8_t* di = c.di->data<int8_t>() + s;
            const int8_t* tx = c.tx->data<int8_t>() + s;
            if (k == 1) kern64<false>(m, sd, q, ep, di, tx, rf + s, ls + s, c.cutoff, c.lrf, c.lls, c.nslots, acc);
            else        kern64<true >(m, sd, q, ep, di, tx, rf + s, ls + s, c.cutoff, c.lrf, c.lls, c.nslots, acc);
        } else {
            c.sd->decode(s, m, sc.bsd.data()); c.q->decode(s, m, sc.bq.data()); c.ep->decode(s, m, sc.bep.data());
            c.di->decode(s, m, sc.bdi.data()); c.tx->decode(s, m, sc.btx.data());
            if (c.flush_every == 0)
                kern128(m, sc.bsd.data(), sc.bq.data(), sc.bep.data(), sc.bdi.data(), sc.btx.data(), rf + s, ls + s,
                        c.cutoff, c.lrf, c.lls, tot);
            else
                kern64<true>(m, sc.bsd.data(), sc.bq.data(), sc.bep.data(), sc.bdi.data(), sc.btx.data(), rf + s, ls + s,
                             c.cutoff, c.lrf, c.lls, c.nslots, acc);
        }
        since++;
    }
    if (c.flush_every > 0) flush(c.nslots, acc, tot);
    std::lock_guard<std::mutex> lk(c.mu);
    for (size_t i = 0; i < (size_t)c.nslots * NF; i++) c.gtot[i] += tot[i];
}

// ---------------------------------------------------------------------------------------------
// Threads started as a binary tree (thread t starts 2t+1 and 2t+2: creation is not serialised), on stacks
// carved from one mapping made up front (no per-thread mmap/mprotect, which would stall other threads' faults).
template <class F>
struct TreePool {
    static constexpr size_t STACK = 1u << 20;   // 1 MiB per thread (only touched pages are faulted in)
    int nt; F& fn; char* stacks = nullptr; std::vector<pthread_t> tid; std::vector<std::pair<TreePool*, int>> arg;
    TreePool(int n, F& f) : nt(n), fn(f), tid(n), arg(n) {
        for (int t = 0; t < nt; t++) arg[t] = {this, t};
        if (nt > 1) {
            void* p = mmap(nullptr, STACK * (size_t)nt, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
            if (p == MAP_FAILED) { std::perror("mmap stacks"); std::_Exit(1); }
            stacks = (char*)p;
        }
    }
    static void* entry(void* a) { auto* pa = (std::pair<TreePool*, int>*)a; pa->first->node(pa->second); return nullptr; }
    void node(int t) {
        int lo = 2 * t + 1, hi = std::min(2 * t + 2, nt - 1);
        for (int ch = lo; ch <= hi; ch++) {
            pthread_attr_t at; pthread_attr_init(&at);
            pthread_attr_setstack(&at, stacks + STACK * (size_t)ch, STACK);
            if (pthread_create(&tid[ch], &at, &TreePool::entry, &arg[ch]) != 0) { std::perror("pthread_create"); std::_Exit(1); }
            pthread_attr_destroy(&at);
        }
        fn(t);
        for (int ch = lo; ch <= hi; ch++) pthread_join(tid[ch], nullptr);
    }
    void go() { node(0); }
};

// ---------------------------------------------------------------------------------------------
static void put_dec(std::string& o, i128 v, int scale) {
    bool neg = v < 0;
    unsigned __int128 u = neg ? (unsigned __int128)(-(v + 1)) + 1 : (unsigned __int128)v;
    char buf[64]; int p = 63; buf[p] = 0;
    int digits = 0;
    do { buf[--p] = char('0' + (int)(u % 10)); u /= 10; digits++; if (digits == scale) buf[--p] = '.'; } while (u != 0 || digits <= scale);
    if (neg) buf[--p] = '-';
    o += buf + p;
}
static void put_avg(std::string& o, i128 sum, i128 cnt) {   // sum in hundredths -> DOUBLE
    long double v = (long double)sum / ((long double)cnt * 100.0L);
    char buf[64]; std::snprintf(buf, sizeof buf, "%.17g", (double)v);
    o += buf;
}
static bool is_byte_key(const adb::Column& c) {
    return (c.enc == adb::Enc::Char1 && c.width == 1) || (c.enc == adb::Enc::Dict && c.width == 1);
}

int main(int argc, char** argv) {
    if (argc < 3) { std::fprintf(stderr, "usage: %s <store_dir> <num_threads>\n", argv[0]); return 2; }
    int T = std::atoi(argv[2]);
    if (T < 1) T = 1;
#ifdef TIMING
    auto now = []{ struct timespec ts; clock_gettime(CLOCK_MONOTONIC, &ts); return ts.tv_sec * 1e3 + ts.tv_nsec * 1e-6; };
    double t0 = now();
#endif
    // Map only the 7 lineitem columns the query reads.
    adb::Store st(argv[1], adb::Store::Want([](const std::string& t, const std::string& col) {
        if (t != "lineitem") return false;
        return col.empty() || col == "l_shipdate" || col == "l_quantity" || col == "l_extendedprice" ||
               col == "l_discount" || col == "l_tax" || col == "l_returnflag" || col == "l_linestatus";
    }));
    const adb::Table& L = st.table("lineitem");
#ifdef TIMING
    std::fprintf(stderr, "store open %.3f ms\n", now() - t0);
#endif

    Ctx c;
    c.n = L.rows;
    c.B = L.block_rows > 0 ? L.block_rows : 16384;
    c.nblocks = (c.n + c.B - 1) / c.B;
    c.cutoff = adb::date("1998-09-02");
    c.sd = &L.col("l_shipdate"); c.q = &L.col("l_quantity"); c.ep = &L.col("l_extendedprice");
    c.di = &L.col("l_discount"); c.tx = &L.col("l_tax"); c.rf = &L.col("l_returnflag"); c.ls = &L.col("l_linestatus");

    // ---- format checks (catalog properties of this store) ----
    for (const adb::Column* x : {c.sd, c.q, c.ep, c.di, c.tx})
        if (x->enc != adb::Enc::Int || !(x->width == 1 || x->width == 2 || x->width == 4 || x->width == 8))
            violated("numeric lineitem column is not enc=int with width 1/2/4/8");
    for (const adb::Column* x : {c.q, c.ep, c.di, c.tx}) {
        const std::string& sc = x->prop("scale");
        if (!(sc.empty() || sc == "2")) violated("DECIMAL column with scale != 2");
    }
    if (!is_byte_key(*c.rf) || !is_byte_key(*c.ls)) violated("l_returnflag/l_linestatus not char1 or 1-byte dict");
    for (const adb::Column* x : {c.sd, c.q, c.ep, c.di, c.tx, c.rf, c.ls})
        if (x->n != c.n) violated("column length != table rows");
    // zone map used only if present with the table's block size
    const adb::Column& sd = *c.sd;
    auto zone_of = [&](const adb::Column& x) -> const int64_t* {
        return (x.zone && x.block_rows == c.B && x.nblocks == c.nblocks) ? x.zone : nullptr;
    };
    c.zone = zone_of(sd);
    c.zrf = zone_of(*c.rf);
    c.zls = zone_of(*c.ls);

    // ---- group slots: byte -> index; bytes outside the recorded [min,max] map to an "invalid" index that
    //      is checked before output (so a wrong min/max fact can never produce a wrong answer) ----
    auto range = [](const adb::Column& k, int& lo, int& hi) {
        lo = 0; hi = 255;
        if (k.enc == adb::Enc::Dict) { lo = 0; hi = (int)k.dict_n - 1; }
        if (!k.prop("min").empty() && !k.prop("max").empty()) { lo = std::max(lo, (int)k.min); hi = std::min(hi, (int)k.max); }
        if (hi < lo) { lo = 0; hi = -1; }
    };
    int rlo, rhi, llo, lhi;
    range(*c.rf, rlo, rhi); range(*c.ls, llo, lhi);
    int rr = rhi - rlo + 1, lr = lhi - llo + 1;   // valid counts; index rr / lr = invalid
    for (int b = 0; b < 256; b++) {
        int ri = (b >= rlo && b <= rhi) ? b - rlo : rr;
        int li = (b >= llo && b <= lhi) ? b - llo : lr;
        c.lrf[b] = (uint16_t)(ri * (lr + 1));
        c.lls[b] = (uint16_t)li;
    }
    c.nslots = (rr + 1) * (lr + 1);
    c.gtot.assign((size_t)(c.nslots + 1) * NF, 0);

    // ---- overflow safety of the int64 paths: per-row bound from the storage widths (not from data facts) ----
    auto wmax = [](const adb::Column& x) -> i128 { return (i128)1 << (8 * x.width - 1); };   // |v| <= 2^(8w-1)
    i128 bep = wmax(*c.ep), bd = wmax(*c.di) + 100, bt = wmax(*c.tx) + 100, bq = wmax(*c.q);
    const i128 LIM = (i128)INT64_MAX;
    i128 rowbound = 0;
    bool fits = true;   // every term (|q|, |ep|, |d|, |ep*(100-d)|, |ep*(100-d)*(100+t)|) <= rowbound
    if (bep > LIM / bd) fits = false;
    else {
        i128 dpb = bep * bd;
        if (dpb > LIM / bt) fits = false;
        else rowbound = std::max({dpb * bt, bq, bep, bd});
    }
    if (fits && rowbound * c.B <= LIM) c.flush_every = std::max<int64_t>(1, (int64_t)(LIM / (rowbound * c.B)));
    else c.flush_every = 0;
    c.native = c.flush_every > 0 && sd.width == 2 && c.q->width == 2 && c.ep->width == 4 && c.di->width == 1 && c.tx->width == 1;
#ifdef TEST_GENERIC   // test builds only: exercise the fallback paths
    c.native = false;
#endif
#ifdef TEST_I128
    c.native = false; c.flush_every = 0;
#endif
    bool avx = false;
#ifdef HAVE_AVX512
    avx = c.native && c.B <= 65536;
#endif

    // ---- run ----
    int nt = (int)std::max<int64_t>(1, std::min<int64_t>(T, c.nblocks));
    // Software prefetch helps a single core keep enough misses in flight (measured ~8% at 1 thread on SF10);
    // with many threads the memory bus is saturated anyway (measured neutral at 32 threads).
    c.prefetch = nt <= 4;
    Dispenser disp(nt, c.nblocks);
    std::vector<Scratch> scr;
    if (!avx) {
        scr.resize(nt);
        for (auto& x : scr) {
            x.acc.assign((size_t)(c.nslots + 1) * SLOT, 0);
            x.tot.assign((size_t)(c.nslots + 1) * NF, 0);
            if (!c.native) { x.bsd.resize(c.B); x.bq.resize(c.B); x.bep.resize(c.B); x.bdi.resize(c.B); x.btx.resize(c.B); }
        }
    }
    auto run = [&](int t) {
#ifdef HAVE_AVX512
        if (avx) { worker_avx(c, disp, t); return; }
#endif
        worker_dense(c, disp, t, scr[t]);
    };
#ifdef TIMING
    for (int rep = 0, reps = getenv("REPS") ? atoi(getenv("REPS")) : 1; rep < reps; rep++) {
    if (rep) { disp = Dispenser(nt, c.nblocks); std::fill(c.gtot.begin(), c.gtot.end(), 0); }
    double ta = now();
#endif
    TreePool<decltype(run)> pool(nt, run);
    pool.go();
#ifdef TIMING
    std::fprintf(stderr, "scan %.3f ms (since t0 %.3f)\n", now() - ta, now() - t0);
    }
#endif

    // ---- output: slots in (returnflag, linestatus) order == byte / dictionary-code order ----
    std::string out;
    for (int ri = 0; ri <= rr; ri++)
        for (int li = 0; li <= lr; li++) {
            const i128* a = &c.gtot[(size_t)(ri * (lr + 1) + li) * NF];
            if (a[F_CNT] == 0) continue;
            if (ri == rr || li == lr) violated("l_returnflag/l_linestatus value outside the recorded min/max");
            if (c.rf->enc == adb::Enc::Char1) out.push_back((char)(ri + rlo)); else out.append(c.rf->dict_value((uint32_t)(ri + rlo)));
            out.push_back('|');
            if (c.ls->enc == adb::Enc::Char1) out.push_back((char)(li + llo)); else out.append(c.ls->dict_value((uint32_t)(li + llo)));
            out.push_back('|');
            put_dec(out, a[F_QTY], 2); out.push_back('|');
            put_dec(out, a[F_EP], 2); out.push_back('|');
            put_dec(out, a[F_DP], 4); out.push_back('|');
            put_dec(out, a[F_CH], 6); out.push_back('|');
            put_avg(out, a[F_QTY], a[F_CNT]); out.push_back('|');
            put_avg(out, a[F_EP], a[F_CNT]); out.push_back('|');
            put_avg(out, a[F_DISC], a[F_CNT]); out.push_back('|');
            put_dec(out, a[F_CNT], 0);
            out.push_back('\n');
        }
    std::fwrite(out.data(), 1, out.size(), stdout);
    std::fflush(stdout);
#ifdef TIMING
    std::fprintf(stderr, "main total %.3f ms\n", now() - t0);
#endif
    std::_Exit(0);
}
