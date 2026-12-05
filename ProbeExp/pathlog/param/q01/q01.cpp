// q01 -- TPC-H Q1 template (cutoff date $1) on an AgentDB store.
//   ./q01 <store_dir> <num_threads> <YYYY-MM-DD>
// Fast path: AVX-512 masked aggregation per zone-map block, zone maps used to skip blocks / skip the
// shipdate test / skip reading the group columns. Generic scalar path for any other encoding/width.
#include "store.h"   // local copy of published/store.h with a lazy-mapping constructor
#include "../../pathlog.h"   // [pathlog] instrumentation: PATH lines on stderr

#include <immintrin.h>
#include <pthread.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <map>
#include <memory>
#include <thread>
#include <type_traits>
#include <unordered_map>

namespace {

typedef __int128 i128;

[[noreturn]] void violated(const char* what) {
    std::fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    std::fflush(stderr);
    std::_Exit(3);
}

struct Tot {   // per group totals (decimal sums in units: q/ep/d 1e-2, dp 1e-4, ch 1e-6)
    uint32_t key = 0;
    i128 q = 0, ep = 0, dp = 0, ch = 0, d = 0;
    int64_t cnt = 0;
};

// ---------------------------------------------------------------------------------------------
// Fast path
// ---------------------------------------------------------------------------------------------
struct Fast {
    const int16_t* ship; const uint8_t* rf; const uint8_t* ls;
    const int16_t* q; const int32_t* ep; const int8_t* d; const int8_t* t;
};
struct BAcc { int64_t q, ep, dp, ch, d, cnt; };

// Aggregates rows [beg, beg+n) for G groups. Returns the number of rows passing the date filter
// (only meaningful when GM != 0; used to verify that the groups cover every qualifying row).
// GM: bit 1 = test l_returnflag, bit 2 = test l_linestatus (a column whose zone map shows a single value in
// this block is not read: every candidate group has that value). GM == 0: G == 1, all rows in one group.
template <int G, bool SHIP, int GM>
__attribute__((noinline)) int64_t kernel(const Fast& F, int64_t beg, int64_t n, int16_t cut,
                                         const uint8_t* rfk, const uint8_t* lsk, BAcc* out) {
    const int16_t* sh = F.ship + beg; const uint8_t* rf = F.rf + beg; const uint8_t* ls = F.ls + beg;
    const int16_t* qp = F.q + beg; const int32_t* ep = F.ep + beg; const int8_t* dp_ = F.d + beg; const int8_t* tp = F.t + beg;
    __m512i aq[G], ae[G], adp[G], ach[G], ad[G], ac[G];
    __m128i rg[G], lg[G];
    for (int g = 0; g < G; g++) {
        aq[g] = ae[g] = adp[g] = ach[g] = ad[g] = ac[g] = _mm512_setzero_si512();
        rg[g] = _mm_set1_epi8((char)rfk[g]); lg[g] = _mm_set1_epi8((char)lsk[g]);
    }
    const __m512i c100 = _mm512_set1_epi64(100), one = _mm512_set1_epi64(1);
    const __m128i cutv = _mm_set1_epi16(cut);
    int64_t qual = 0;
    auto body = [&](int64_t i, __mmask8 lm, auto tailc) __attribute__((always_inline)) {
        constexpr bool TAIL = decltype(tailc)::value;
        __m128i qv8, dv8, tv8;
        if constexpr (TAIL) {
            qv8 = _mm_maskz_loadu_epi16(lm, qp + i);
            dv8 = _mm_maskz_loadu_epi8(lm, dp_ + i);
            tv8 = _mm_maskz_loadu_epi8(lm, tp + i);
        } else {
            qv8 = _mm_loadu_si128((const __m128i*)(qp + i));
            dv8 = _mm_loadl_epi64((const __m128i*)(dp_ + i));
            tv8 = _mm_loadl_epi64((const __m128i*)(tp + i));
        }
        __m256i e32 = TAIL ? _mm256_maskz_loadu_epi32(lm, ep + i) : _mm256_loadu_si256((const __m256i*)(ep + i));
        __m512i qv = _mm512_cvtepi16_epi64(qv8);
        __m512i ev = _mm512_cvtepi32_epi64(e32);
        __m512i dv = _mm512_cvtepi8_epi64(dv8);
        __m512i tv = _mm512_cvtepi8_epi64(tv8);
        __m512i dpv = _mm512_mul_epi32(ev, _mm512_sub_epi64(c100, dv));     // ep*(100-d), fits int32 (checked)
        __m512i chv = _mm512_mul_epi32(dpv, _mm512_add_epi64(c100, tv));    // * (100+t) -> int64
        __mmask8 m = lm;
        if constexpr (SHIP) {
            __m128i s = TAIL ? _mm_maskz_loadu_epi16(lm, sh + i) : _mm_loadu_si128((const __m128i*)(sh + i));
            m &= _mm_cmple_epi16_mask(s, cutv);
        }
        if constexpr (GM != 0) {
            qual += __builtin_popcount((unsigned)m);
            __m128i rv, lv;
            if constexpr (GM & 1) rv = TAIL ? _mm_maskz_loadu_epi8(lm, rf + i) : _mm_loadl_epi64((const __m128i*)(rf + i));
            if constexpr (GM & 2) lv = TAIL ? _mm_maskz_loadu_epi8(lm, ls + i) : _mm_loadl_epi64((const __m128i*)(ls + i));
            for (int g = 0; g < G; g++) {
                __mmask8 mg = m;
                if constexpr (GM & 1) mg &= (__mmask8)_mm_cmpeq_epi8_mask(rv, rg[g]);
                if constexpr (GM & 2) mg &= (__mmask8)_mm_cmpeq_epi8_mask(lv, lg[g]);
                aq[g] = _mm512_mask_add_epi64(aq[g], mg, aq[g], qv);
                ae[g] = _mm512_mask_add_epi64(ae[g], mg, ae[g], ev);
                adp[g] = _mm512_mask_add_epi64(adp[g], mg, adp[g], dpv);
                ach[g] = _mm512_mask_add_epi64(ach[g], mg, ach[g], chv);
                ad[g] = _mm512_mask_add_epi64(ad[g], mg, ad[g], dv);
                ac[g] = _mm512_mask_add_epi64(ac[g], mg, ac[g], one);
            }
        } else if constexpr (SHIP || TAIL) {
            aq[0] = _mm512_mask_add_epi64(aq[0], m, aq[0], qv);
            ae[0] = _mm512_mask_add_epi64(ae[0], m, ae[0], ev);
            adp[0] = _mm512_mask_add_epi64(adp[0], m, adp[0], dpv);
            ach[0] = _mm512_mask_add_epi64(ach[0], m, ach[0], chv);
            ad[0] = _mm512_mask_add_epi64(ad[0], m, ad[0], dv);
            ac[0] = _mm512_mask_add_epi64(ac[0], m, ac[0], one);
        } else {   // every row qualifies and belongs to the single group (masked-out tail lanes are zero)
            aq[0] = _mm512_add_epi64(aq[0], qv);
            ae[0] = _mm512_add_epi64(ae[0], ev);
            adp[0] = _mm512_add_epi64(adp[0], dpv);
            ach[0] = _mm512_add_epi64(ach[0], chv);
            ad[0] = _mm512_add_epi64(ad[0], dv);
            ac[0] = _mm512_add_epi64(ac[0], one);
        }
    };
    const int64_t nf = n & ~(int64_t)7;
    for (int64_t i = 0; i < nf; i += 8) body(i, (__mmask8)0xFF, std::false_type{});
    if (n & 7) body(nf, (__mmask8)((1u << (n & 7)) - 1), std::true_type{});
    for (int g = 0; g < G; g++) {
        out[g].q = _mm512_reduce_add_epi64(aq[g]);
        out[g].ep = _mm512_reduce_add_epi64(ae[g]);
        out[g].dp = _mm512_reduce_add_epi64(adp[g]);
        out[g].ch = _mm512_reduce_add_epi64(ach[g]);
        out[g].d = _mm512_reduce_add_epi64(ad[g]);
        out[g].cnt = _mm512_reduce_add_epi64(ac[g]);
    }
    return qual;
}

typedef int64_t (*KFn)(const Fast&, int64_t, int64_t, int16_t, const uint8_t*, const uint8_t*, BAcc*);
template <int G, int GM> constexpr KFn pick2(bool ship) { return ship ? &kernel<G, true, GM> : &kernel<G, false, GM>; }
template <int G> constexpr KFn pick(bool ship, int gm) { return gm == 1 ? pick2<G, 1>(ship) : gm == 2 ? pick2<G, 2>(ship) : pick2<G, 3>(ship); }

struct FastWorker {
    std::vector<Tot> groups;
    int find_or_add(uint32_t key) {
        for (size_t i = 0; i < groups.size(); i++) if (groups[i].key == key) return (int)i;
        Tot t; t.key = key; groups.push_back(t); return (int)groups.size() - 1;
    }
    void add(int gi, const BAcc& a) {
        Tot& t = groups[gi];
        t.q += a.q; t.ep += a.ep; t.dp += a.dp; t.ch += a.ch; t.d += a.d; t.cnt += a.cnt;
    }
    // run the GMASK kernel over the listed groups (any number, in passes of <=4); returns covered rows
    int64_t run_groups(const Fast& F, int64_t beg, int64_t n, int16_t cut, bool ship, int gm, const std::vector<int>& gl,
                       int64_t* qual) {
        int64_t covered = 0;
        for (size_t p = 0; p < gl.size(); p += 4) {
            int k = (int)std::min<size_t>(4, gl.size() - p);
            uint8_t rk[4], lk[4]; BAcc out[4];
            for (int j = 0; j < k; j++) { uint32_t key = groups[gl[p + j]].key; rk[j] = (uint8_t)(key >> 16); lk[j] = (uint8_t)key; }
            KFn f = k == 1 ? pick<1>(ship, gm) : k == 2 ? pick<2>(ship, gm) : k == 3 ? pick<3>(ship, gm) : pick<4>(ship, gm);
            int64_t qq = f(F, beg, n, cut, rk, lk, out);
            if (qual) { *qual = qq; qual = nullptr; }
            for (int j = 0; j < k; j++) { add(gl[p + j], out[j]); covered += out[j].cnt; }
        }
        return covered;
    }
};

// Block scheduler: thread i owns a contiguous block range (threads touch disjoint parts of the mappings, so
// their page faults do not contend on the same page-table pages); a thread that finishes its range steals
// blocks from the others' ranges.
struct alignas(64) Range { std::atomic<int64_t> next{0}; int64_t end = 0; };
struct Sched {
    std::unique_ptr<Range[]> r; int T; const std::vector<int64_t>* blocks;   // block ids to process
    Sched(const std::vector<int64_t>& bl, int T_) : r(new Range[T_]), T(T_), blocks(&bl) {
        int64_t nb = (int64_t)bl.size();
        for (int i = 0; i < T; i++) { r[i].next.store(nb * i / T, std::memory_order_relaxed); r[i].end = nb * (i + 1) / T; }
    }
    int64_t get(int self) {
        for (int k = 0; k < T; k++) {
            Range& x = r[(self + k) % T];
            if (x.next.load(std::memory_order_relaxed) >= x.end) continue;
            int64_t b = x.next.fetch_add(1, std::memory_order_relaxed);
            if (b < x.end) return (*blocks)[b];
        }
        return -1;
    }
};

struct Ctx {
    const adb::Column *ship, *rf, *ls, *q, *ep, *d, *t;
    int64_t rows, nblocks, B;
    int32_t cut;          // cutoff in days
};

void fast_worker(const Ctx& C, const Fast& F, Sched& S, int self, FastWorker& W) {
    const int64_t B = C.B;
    // cutoff clamped to the int16 domain of the shipdate column
    const bool all_pass = C.cut >= 32767;
    const int16_t cut = (int16_t)std::max<int32_t>(-32768, std::min<int32_t>(32767, C.cut));
    std::vector<int> cand, fresh;
    for (;;) {
        int64_t b = S.get(self);
        if (b < 0) break;
        int64_t beg = b * B, n = std::min(B, C.rows - beg);
        bool ship = !all_pass;
        if (ship && C.ship->zone) {
            if (C.ship->zone_min(b) > C.cut) continue;            // no row qualifies
            if (C.ship->zone_max(b) <= C.cut) ship = false;       // every row qualifies
        }
        int64_t rlo = 0, rhi = 255, llo = 0, lhi = 255;
        if (C.rf->zone) { rlo = C.rf->zone_min(b); rhi = C.rf->zone_max(b); }
        if (C.ls->zone) { llo = C.ls->zone_min(b); lhi = C.ls->zone_max(b); }
        if (rlo == rhi && llo == lhi) {                            // single group in this block: no group test
            int gi = W.find_or_add(((uint32_t)rlo << 16) | (uint32_t)llo);
            BAcc a;
            if (ship) kernel<1, true, 0>(F, beg, n, cut, nullptr, nullptr, &a);
            else kernel<1, false, 0>(F, beg, n, cut, nullptr, nullptr, &a);
            W.add(gi, a);
            continue;
        }
        cand.clear();
        for (size_t i = 0; i < W.groups.size(); i++) {
            uint32_t k = W.groups[i].key; int64_t r = k >> 16, l = k & 0xFFFF;
            if (r >= rlo && r <= rhi && l >= llo && l <= lhi) cand.push_back((int)i);
        }
        int64_t qual = -1, covered = 0;
        const int gm = (rlo != rhi ? 1 : 0) | (llo != lhi ? 2 : 0);
        if (!cand.empty()) covered = W.run_groups(F, beg, n, cut, ship, gm, cand, &qual);
        if (qual == covered) continue;
        // discovery: (rf,ls) pairs of qualifying rows that are not among the candidates
        fresh.clear();
        std::vector<uint32_t> keys;
        for (int ci : cand) keys.push_back(W.groups[ci].key);
        int64_t qn = 0;
        for (int64_t i = beg; i < beg + n; i++) {
            if (ship && F.ship[i] > cut) continue;
            qn++;
            uint32_t k = ((uint32_t)F.rf[i] << 16) | F.ls[i];
            if (std::find(keys.begin(), keys.end(), k) == keys.end()) { keys.push_back(k); fresh.push_back(W.find_or_add(k)); }
        }
        if (!fresh.empty()) covered += W.run_groups(F, beg, n, cut, ship, gm, fresh, nullptr);
        if (covered != qn) PL_REFUSE("internal.group_coverage"), violated("internal: group coverage mismatch");
    }
}

// ---------------------------------------------------------------------------------------------
// Generic path (any Int width, Char1 or Dict group columns), scalar, exact with overflow checks
// ---------------------------------------------------------------------------------------------
void generic_worker(const Ctx& C, Sched& S, int self, std::unordered_map<uint32_t, Tot>& G) {
    const int64_t B = C.B;
    std::vector<int64_t> sh(B), q(B), ep(B), d(B), t(B), rf(B), ls(B);
    for (;;) {
        int64_t b = S.get(self);
        if (b < 0) break;
        int64_t beg = b * B, n = std::min(B, C.rows - beg);
        if (C.ship->zone && C.ship->zone_min(b) > C.cut) continue;
        C.ship->decode(beg, n, sh.data()); C.q->decode(beg, n, q.data()); C.ep->decode(beg, n, ep.data());
        C.d->decode(beg, n, d.data()); C.t->decode(beg, n, t.data());
        C.rf->decode(beg, n, rf.data()); C.ls->decode(beg, n, ls.data());
        Tot* last = nullptr;
        for (int64_t i = 0; i < n; i++) {
            if (sh[i] > C.cut) continue;
            uint32_t key = ((uint32_t)rf[i] << 16) | (uint32_t)ls[i];
            if (!last || last->key != key) { last = &G[key]; last->key = key; }
            i128 dp = (i128)ep[i] * (i128)(100 - d[i]);          // |.| < 1e17 * 1e17: no overflow
            i128 ch;
            bool ov = __builtin_mul_overflow(dp, (i128)(100 + t[i]), &ch);
            ov |= __builtin_add_overflow(last->ch, ch, &last->ch);
            ov |= __builtin_add_overflow(last->dp, dp, &last->dp);
            if (ov) PL_REFUSE("overflow.int128"), violated("decimal arithmetic overflow beyond 128 bits");
            last->q += q[i]; last->ep += ep[i]; last->d += d[i]; last->cnt++;
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Output
// ---------------------------------------------------------------------------------------------
void put_i128(std::string& o, i128 v) {
    if (v < 0) { o.push_back('-'); v = -v; }
    char buf[48]; int n = 0;
    unsigned __int128 u = (unsigned __int128)v;
    do { buf[n++] = char('0' + (int)(u % 10)); u /= 10; } while (u);
    while (n) o.push_back(buf[--n]);
}
void put_dec(std::string& o, i128 v, int scale) {
    bool neg = v < 0;
    unsigned __int128 u = neg ? (unsigned __int128)(-v) : (unsigned __int128)v;
    unsigned __int128 p = 1; for (int i = 0; i < scale; i++) p *= 10;
    if (neg) o.push_back('-');
    put_i128(o, (i128)(u / p));
    o.push_back('.');
    std::string f; unsigned __int128 r = u % p;
    for (int i = 0; i < scale; i++) { f.push_back(char('0' + (int)(r % 10))); r /= 10; }
    o.append(f.rbegin(), f.rend());
}
void put_dbl(std::string& o, long double v) {
    char buf[64]; std::snprintf(buf, sizeof buf, "%.17g", (double)v); o += buf;
}
void put_str(std::string& o, const adb::Column& c, uint32_t code) {
    if (c.enc == adb::Enc::Char1) o.push_back((char)code);
    else { auto s = c.dict_value(code); o.append(s.data(), s.size()); }
}

// Minimal catalog reader for the 7 lineitem columns this query needs (int / char1 encodings only): parses
// only the lineitem lines of catalog.txt and maps only these .v/.z files. Returns false (caller then uses
// the full store.h reader) if anything is not in that simple form.
const char* const kCols[7] = {"l_shipdate", "l_returnflag", "l_linestatus", "l_quantity", "l_extendedprice", "l_discount", "l_tax"};
const void* lite_map(const std::string& path, size_t expect) {
    int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) return nullptr;
    struct stat sb;
    if (fstat(fd, &sb) != 0 || (size_t)sb.st_size != expect) { ::close(fd); return nullptr; }
    if (expect == 0) { ::close(fd); static const uint64_t z[2] = {0, 0}; return z; }
    void* p = mmap(nullptr, expect, PROT_READ, MAP_SHARED, fd, 0);
    ::close(fd);
    return p == MAP_FAILED ? nullptr : p;
}
bool lite_open(const std::string& dir, adb::Column* cols, int64_t* rows, int64_t* block) {
    int fd = ::open((dir + "/catalog.txt").c_str(), O_RDONLY);
    if (fd < 0) return false;
    std::string txt; char buf[65536]; ssize_t r;
    while ((r = ::read(fd, buf, sizeof buf)) > 0) txt.append(buf, (size_t)r);
    ::close(fd);
    bool have_table = false, seen[7] = {false, false, false, false, false, false, false}, fmt_ok = false;
    std::vector<std::string_view> w;
    for (size_t p = 0; p < txt.size();) {
        size_t e = txt.find('\n', p); if (e == std::string::npos) e = txt.size();
        std::string_view line(txt.data() + p, e - p); p = e + 1;
        bool is_store = line.compare(0, 6, "store ") == 0;
        bool is_table = line.compare(0, 15, "table lineitem ") == 0;
        bool is_col = line.compare(0, 13, "col lineitem ") == 0;
        if (!is_store && !is_table && !is_col) continue;
        w.clear();
        for (size_t i = 0; i < line.size();) {
            while (i < line.size() && (line[i] == ' ' || line[i] == '\t')) i++;
            size_t j = i; while (j < line.size() && line[j] != ' ' && line[j] != '\t') j++;
            if (j > i) w.push_back(line.substr(i, j - i));
            i = j;
        }
        auto kv = [&](std::string_view key, std::string_view* val) {
            for (size_t i = 1; i < w.size(); i++) {
                size_t eq = w[i].find('=');
                if (eq != std::string_view::npos && w[i].substr(0, eq) == key) { *val = w[i].substr(eq + 1); return true; }
            }
            return false;
        };
        auto num = [&](std::string_view key, int64_t dflt) {
            std::string_view v; if (!kv(key, &v)) return dflt;
            return (int64_t)std::strtoll(std::string(v).c_str(), nullptr, 10);
        };
        if (is_store) { std::string_view v; fmt_ok = kv("format", &v) && v == "adb1"; continue; }
        if (is_table) { *rows = num("rows", -1); *block = num("block", -1); have_table = true; continue; }
        if (w.size() < 3) return false;
        int k = -1;
        for (int i = 0; i < 7; i++) if (w[2] == kCols[i]) k = i;
        if (k < 0) continue;
        if (!have_table || *rows < 0 || *block <= 0) return false;
        adb::Column& c = cols[k];
        std::string_view enc; if (!kv("enc", &enc)) return false;
        if (enc == "int") c.enc = adb::Enc::Int; else if (enc == "char1") c.enc = adb::Enc::Char1; else return false;
        c.table = "lineitem"; c.name = std::string(w[2]); c.kind = "col";
        c.width = (int)num("width", 0); c.n = num("n", *rows);
        c.min = num("min", 0); c.max = num("max", 0); c.ndv = num("ndv", -1);
        c.sorted = num("sorted", 0) == 1; c.strict = num("strict", 0) == 1;
        if (!(c.width == 1 || c.width == 2 || c.width == 4 || c.width == 8) || c.n != *rows) return false;
        if (c.enc == adb::Enc::Char1 && c.width != 1) return false;
        std::string base = dir + "/lineitem/" + c.name;
        c.values = lite_map(base + ".v", (size_t)c.n * (size_t)c.width);
        if (!c.values) return false;
        if (k < 3 && num("zone", 0) == 1) {   // zone maps are used only for l_shipdate, l_returnflag, l_linestatus
            c.block_rows = *block; c.nblocks = c.n == 0 ? 0 : (c.n + *block - 1) / *block;
            c.zone = (const int64_t*)lite_map(base + ".z", (size_t)c.nblocks * 16);
            if (!c.zone) return false;
        }
        seen[k] = true;
    }
    if (!fmt_ok) return false;
    for (bool b : seen) if (!b) return false;
    return true;
}

// Run fn(i) for i in [0, T) on T threads (caller is thread 0). Threads are started as a binary tree (spawn
// latency ~log2(T) creations instead of T-1) on stacks carved from one preallocated mapping (no per-thread
// mmap/mprotect).
struct Spawner {
    int T; const std::function<void(int)>* fn; char* arena; size_t ss;
    struct Arg { Spawner* s; int i; };
    std::vector<Arg> args;
    static void* entry(void* p) { Arg* a = (Arg*)p; a->s->node(a->i); return nullptr; }
    void node(int i) {
        pthread_t th[2]; int nc = 0;
        for (int c = 2 * i + 1; c <= 2 * i + 2 && c < T; c++) {
            pthread_attr_t at; pthread_attr_init(&at);
            if (arena) pthread_attr_setstack(&at, arena + ss * (size_t)c, ss);
            if (pthread_create(&th[nc], &at, &Spawner::entry, &args[c]) == 0) nc++;
            else { pthread_attr_destroy(&at); node(c); continue; }   // could not spawn: run that subtree here
            pthread_attr_destroy(&at);
        }
        (*fn)(i);
        for (int k = 0; k < nc; k++) pthread_join(th[k], nullptr);
    }
};
void run_threads(int T, const std::function<void(int)>& fn) {
    Spawner s; s.T = T; s.fn = &fn; s.ss = (size_t)1 << 20; s.arena = nullptr;
    if (T > 1) {
        void* p = mmap(nullptr, s.ss * (size_t)T, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
        if (p != MAP_FAILED) s.arena = (char*)p;
    }
    s.args.resize(T);
    for (int i = 0; i < T; i++) s.args[i] = {&s, i};
    s.node(0);
}

bool parse_date(const char* s, int32_t* out) {
    if (std::strlen(s) != 10 || s[4] != '-' || s[7] != '-') return false;
    for (int i : {0, 1, 2, 3, 5, 6, 8, 9}) if (s[i] < '0' || s[i] > '9') return false;
    int y = (s[0] - '0') * 1000 + (s[1] - '0') * 100 + (s[2] - '0') * 10 + (s[3] - '0');
    int m = (s[5] - '0') * 10 + (s[6] - '0'), d = (s[8] - '0') * 10 + (s[9] - '0');
    static const int md[] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    if (m < 1 || m > 12 || d < 1) return false;
    bool leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    if (d > md[m - 1] + (m == 2 && leap)) return false;
    *out = adb::days_from_civil(y, (unsigned)m, (unsigned)d);
    return true;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc != 4) { std::fprintf(stderr, "usage: %s <store_dir> <num_threads> <cutoff YYYY-MM-DD>\n", argv[0]); return 2; }
    int nt = std::atoi(argv[2]); if (nt < 1) nt = 1;
    int32_t cut;
    if (!parse_date(argv[3], &cut)) { std::fprintf(stderr, "bad date %s\n", argv[3]); return 2; }

    const bool timing = std::getenv("Q01_TIMING") != nullptr;
    auto T0 = std::chrono::steady_clock::now();
    auto ms = [&] { return std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - T0).count(); };
    Ctx C;
    static adb::Column lite[7];
    int64_t rows = 0, block = 0;
    std::unique_ptr<adb::Store> st;
    if (lite_open(argv[1], lite, &rows, &block) && !std::getenv("Q01_NO_LITE")) {
        PL_FAST("reader.lite_catalog");
        C.rows = rows; C.B = block;
        C.ship = &lite[0]; C.rf = &lite[1]; C.ls = &lite[2]; C.q = &lite[3]; C.ep = &lite[4]; C.d = &lite[5]; C.t = &lite[6];
    } else {   // general reader (e.g. dictionary-encoded flag columns)
        PL_GENERAL("reader.lite_catalog");
        st.reset(new adb::Store(argv[1], "lineitem", std::vector<std::string>(kCols, kCols + 7)));
        const adb::Table& L = st->table("lineitem");
        C.rows = L.rows; C.B = L.block_rows;
        C.ship = &L.col("l_shipdate"); C.rf = &L.col("l_returnflag"); C.ls = &L.col("l_linestatus");
        C.q = &L.col("l_quantity"); C.ep = &L.col("l_extendedprice"); C.d = &L.col("l_discount"); C.t = &L.col("l_tax");
    }
    if (timing) std::fprintf(stderr, "open %.3f\n", ms());
    if (C.B <= 0) PL_REFUSE("format.block_rows"), violated("block_rows <= 0");
    C.cut = cut;
    C.nblocks = (C.rows + C.B - 1) / C.B;
    for (const adb::Column* c : {C.ship, C.q, C.ep, C.d, C.t})
        if (c->enc != adb::Enc::Int || c->n != C.rows) PL_REFUSE("format.numeric_enc_int"), violated("numeric/date lineitem column not enc=int with n=rows");
    for (const adb::Column* c : {C.rf, C.ls})
        if (!(c->enc == adb::Enc::Char1 || c->enc == adb::Enc::Dict) || c->n != C.rows) PL_REFUSE("enc.flags_char1"), violated("l_returnflag/l_linestatus not char1/dict");
    // zone maps are only used when they cover every block of the table
    for (const adb::Column* c : {C.ship, C.rf, C.ls})
        if (c->zone && (c->block_rows != C.B || c->nblocks != C.nblocks)) PL_REFUSE("format.zone_geometry"), violated("zone map geometry");

    auto amax = [](const adb::Column* c) { return std::max(std::llabs(c->min), std::llabs(c->max)); };
    bool fast = C.ship->width == 2 && C.q->width == 2 && C.ep->width == 4 && C.d->width == 1 && C.t->width == 1 &&
                C.rf->enc == adb::Enc::Char1 && C.ls->enc == adb::Enc::Char1;
    const bool pl_w = C.ship->width == 2 && C.q->width == 2 && C.ep->width == 4 && C.d->width == 1 && C.t->width == 1;
    PL_DECIDE("col_widths", pl_w);
    PL_DECIDE("enc.flags_char1", C.rf->enc == adb::Enc::Char1 && C.ls->enc == adb::Enc::Char1);
    const bool pl_pre = fast;   // widths and encodings fit the SIMD kernel
    // ep*(100-d) must fit int32 (vpmuldq on 32-bit operands); bounds from the recorded exact min/max
    if (fast) {
        int64_t dmax = std::max(std::llabs(100 - C.d->min), std::llabs(100 - C.d->max));
        if ((i128)amax(C.ep) * dmax > (i128)INT32_MAX) fast = false;
        // and the value ranges must be consistent with the stored width (they are, by construction)
        if (amax(C.ep) > INT32_MAX || std::llabs(100 - C.d->min) > 228 || std::llabs(100 - C.d->max) > 228) fast = false;
    }
    // per-lane int64 accumulators hold at most block_rows/8 rows of |ch| < 2^31*228 (< 2^39): bound the block size
    if (C.B > (int64_t)1 << 20) fast = false;
    if (pl_pre) PL_DECIDE("minmax.arith_bound", fast);
    if (std::getenv("Q01_FORCE_GENERIC")) fast = false;

    // blocks that can contain qualifying rows (zone map of l_shipdate); thread count adapted to the work:
    // at least kMinBlocksPerThread blocks per thread, since starting a thread costs about as much as a few blocks
    std::vector<int64_t> blocks; blocks.reserve(C.nblocks);
    for (int64_t b = 0; b < C.nblocks; b++)
        if (!C.ship->zone || C.ship->zone_min(b) <= C.cut) blocks.push_back(b);
    const int64_t kMinBlocksPerThread = 12;   // tuned on SF1 (8..24 all within noise; 1 and 32 clearly worse)
    int T = (int)std::max<int64_t>(1, std::min<int64_t>(nt, ((int64_t)blocks.size() + kMinBlocksPerThread - 1) / kMinBlocksPerThread));
    std::map<uint32_t, Tot> res;
    if (C.rows > 0) {
        PL_DECIDE("zone.l_shipdate", C.ship->zone != nullptr);
        if (fast) {
            if (!blocks.empty()) { PL_DECIDE("zone.l_returnflag", C.rf->zone != nullptr); PL_DECIDE("zone.l_linestatus", C.ls->zone != nullptr); }
            Fast F{C.ship->data<int16_t>(), C.rf->data<uint8_t>(), C.ls->data<uint8_t>(), C.q->data<int16_t>(),
                   C.ep->data<int32_t>(), C.d->data<int8_t>(), C.t->data<int8_t>()};
            std::vector<FastWorker> W(T);
            Sched S(blocks, T);
            run_threads(T, [&](int i) { fast_worker(C, F, S, i, W[i]); });
            if (timing) std::fprintf(stderr, "scan %.3f\n", ms());
            for (auto& w : W) for (auto& g : w.groups) {
                if (g.cnt == 0) continue;
                Tot& r = res[g.key]; r.key = g.key;
                r.q += g.q; r.ep += g.ep; r.dp += g.dp; r.ch += g.ch; r.d += g.d; r.cnt += g.cnt;
            }
        } else {
            std::vector<std::unordered_map<uint32_t, Tot>> W(T);
            Sched S(blocks, T);
            run_threads(T, [&](int i) { generic_worker(C, S, i, W[i]); });
            for (auto& w : W) for (auto& kv : w) {
                const Tot& g = kv.second;
                if (g.cnt == 0) continue;
                Tot& r = res[g.key]; r.key = g.key;
                bool ov = __builtin_add_overflow(r.ch, g.ch, &r.ch);
                ov |= __builtin_add_overflow(r.dp, g.dp, &r.dp);
                if (ov) PL_REFUSE("overflow.int128"), violated("decimal arithmetic overflow beyond 128 bits");
                r.q += g.q; r.ep += g.ep; r.d += g.d; r.cnt += g.cnt;
            }
        }
    }
    std::string o;
    for (auto& kv : res) {
        const Tot& g = kv.second;
        put_str(o, *C.rf, g.key >> 16); o.push_back('|');
        put_str(o, *C.ls, g.key & 0xFFFF); o.push_back('|');
        put_dec(o, g.q, 2); o.push_back('|');
        put_dec(o, g.ep, 2); o.push_back('|');
        put_dec(o, g.dp, 4); o.push_back('|');
        put_dec(o, g.ch, 6); o.push_back('|');
        long double c = (long double)g.cnt;
        put_dbl(o, (long double)g.q / 100.0L / c); o.push_back('|');
        put_dbl(o, (long double)g.ep / 100.0L / c); o.push_back('|');
        put_dbl(o, (long double)g.d / 100.0L / c); o.push_back('|');
        put_i128(o, g.cnt); o.push_back('\n');
    }
    std::fwrite(o.data(), 1, o.size(), stdout);
    std::fflush(stdout);
    std::_Exit(0);
}
