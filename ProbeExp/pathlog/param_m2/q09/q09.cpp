// q09.cpp -- AgentDB round 4, template q09 (TPC-H Q9 with contains(p_name, $1)).
//
//   ./q09 <store_dir> <num_threads> <substring>
//
// SELECT n_name, year(o_orderdate), sum(l_extendedprice*(1-l_discount) - ps_supplycost*l_quantity)
// FROM lineitem JOIN part JOIN supplier JOIN partsupp JOIN orders JOIN nation  WHERE contains(p_name, $1)
// GROUP BY 1,2 ORDER BY 1, 2 DESC
//
// Plan (fast path; every precondition is read from the opened store and checked, see the report):
//   phase 1  parallel substring scan of part.p_name -> bitmap over part rows (+ check "every part has exactly
//            2^s partsupp rows, in part order", i.e. ps_offsets[p] == p << s)
//   phase 2  parallel scan of lineitem.l_partsupp_row (4 B/row): part row = psrow >> s -> bitmap test;
//            matching rows: supplycost / supplier via the partsupp row, nation via supplier, year = constant
//            per row range (lineitem is stored in orders order and orders are sorted by o_orderdate).
// Fallbacks: scan l_partkey_row when the fan-out is not uniform; a fully general row-at-a-time path (rowid
// columns checked for -1, __int128 sums, hash aggregation) when any recorded fact does not hold.
#include "store.h"   // unmodified copy of published/store.h: adb::Column (get/str/dict_match), date helpers
#include "../../pathlog.h"   // [pathlog] instrumentation: PATH lines on stderr

#include <immintrin.h>
#include <pthread.h>
#include <time.h>

#include <algorithm>
#include <atomic>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

typedef int64_t i64;
typedef uint64_t u64;
typedef __int128 i128;
typedef unsigned __int128 u128;

namespace {

#ifdef TIMING
double now_ms() { timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec * 1e3 + t.tv_nsec * 1e-6; }
double T0;
#define TICK(label) std::fprintf(stderr, "[%8.3f ms] %s\n", now_ms() - T0, label)
#else
#define TICK(label) (void)0
#endif

[[noreturn]] void die(const char* what, const std::string& arg = std::string()) {
    std::fprintf(stderr, "q09: %s %s\n", what, arg.c_str());
    _exit(1);
}
[[noreturn]] void violated(const char* what) {
    std::fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    _exit(3);
}

// ------------------------------------------------------------------------------------------------------------
// Minimal catalog reader: same grammar as store.h (CATALOG.md section 7), but it only keeps the 6 tables and
// 15 columns this query can touch and maps a column's files on demand (store.h maps all ~150 files).
// ------------------------------------------------------------------------------------------------------------
enum { T_PART, T_PARTSUPP, T_SUPPLIER, T_NATION, T_ORDERS, T_LINEITEM, NT };
const char* const TNAMES[NT] = {"part", "partsupp", "supplier", "nation", "orders", "lineitem"};
enum { C_P_NAME, C_P_PSOFF, C_PS_COST, C_PS_SUPROW, C_S_NATROW, C_N_NAME, C_O_DATE, C_O_LIOFF,
       C_L_PSROW, C_L_PARTROW, C_L_SUPROW, C_L_ORDROW, C_L_EP, C_L_DISC, C_L_QTY, NC };
const struct { int t; const char* name; } COLS[NC] = {
    {T_PART, "p_name"}, {T_PART, "ps_offsets"}, {T_PARTSUPP, "ps_supplycost"}, {T_PARTSUPP, "ps_suppkey_row"},
    {T_SUPPLIER, "s_nationkey_row"}, {T_NATION, "n_name"}, {T_ORDERS, "o_orderdate"}, {T_ORDERS, "li_offsets"},
    {T_LINEITEM, "l_partsupp_row"}, {T_LINEITEM, "l_partkey_row"}, {T_LINEITEM, "l_suppkey_row"},
    {T_LINEITEM, "l_orderkey_row"}, {T_LINEITEM, "l_extendedprice"}, {T_LINEITEM, "l_discount"}, {T_LINEITEM, "l_quantity"}};

struct Cat {
    std::string dir, buf;
    struct Tab {
        bool present = false; i64 rows = 0, block = 16384;
        std::vector<std::pair<std::string_view, std::string_view>> facts;
        bool fact_true(std::string_view k) const { for (auto& f : facts) if (f.first == k) return f.second == "1"; return false; }
    } tab[NT];
    adb::Column col[NC];
    bool have[NC] = {}, zone[NC] = {}, mapped[NC] = {};

    static i64 num(std::string_view v) { return std::strtoll(std::string(v).c_str(), nullptr, 10); }

    const void* map(const std::string& rel, size_t expect) {
        std::string path = dir + "/" + rel;
        int fd = ::open(path.c_str(), O_RDONLY);
        if (fd < 0) die("cannot open", path);
        struct stat sb;
        if (fstat(fd, &sb) != 0) die("cannot stat", path);
        size_t n = (size_t)sb.st_size;
        if (expect != (size_t)-1 && n != expect) die("unexpected file size:", path);
        if (n == 0) { ::close(fd); static const u64 zero[2] = {0, 0}; return zero; }
        void* p = mmap(nullptr, n, PROT_READ, MAP_SHARED, fd, 0);
        ::close(fd);
        if (p == MAP_FAILED) die("mmap failed:", path);
        return p;
    }
    void load(const char* d) {
        dir = d;
        std::string path = dir + "/catalog.txt";
        int fd = ::open(path.c_str(), O_RDONLY);
        if (fd < 0) die("cannot open", path);
        struct stat sb;
        if (fstat(fd, &sb) != 0) die("cannot stat", path);
        buf.resize((size_t)sb.st_size);
        size_t got = 0;
        while (got < buf.size()) { ssize_t r = ::read(fd, &buf[got], buf.size() - got); if (r <= 0) break; got += (size_t)r; }
        ::close(fd);
        buf.resize(got);
        const char* p = buf.data(); const char* e = p + buf.size();
        while (p < e) {
            const char* nl = (const char*)std::memchr(p, '\n', (size_t)(e - p));
            if (!nl) nl = e;
            const char* q = p; const char* le = nl; p = nl + 1;
            auto tok = [&]() -> std::string_view {
                while (q < le && (*q == ' ' || *q == '\t')) q++;
                const char* b = q;
                while (q < le && *q != ' ' && *q != '\t') q++;
                return std::string_view(b, (size_t)(q - b));
            };
            std::string_view kind = tok();
            if (kind.empty() || kind[0] == '#' || kind == "store") continue;
            std::string_view tn = tok();
            int ti = -1;
            for (int x = 0; x < NT; x++) if (tn == TNAMES[x]) ti = x;
            if (ti < 0) continue;
            Tab& t = tab[ti];
            if (kind == "table") {
                t.present = true;
                for (std::string_view w = tok(); !w.empty(); w = tok()) {
                    size_t eq = w.find('=');
                    if (eq == std::string_view::npos) continue;
                    if (w.substr(0, eq) == "rows") t.rows = num(w.substr(eq + 1));
                    else if (w.substr(0, eq) == "block") t.block = num(w.substr(eq + 1));
                }
            } else if (kind == "fact") {
                std::string_view w = tok();
                size_t eq = w.find('=');
                if (eq != std::string_view::npos) t.facts.emplace_back(w.substr(0, eq), w.substr(eq + 1));
            } else if (kind == "col" || kind == "rowid" || kind == "aux") {
                std::string_view cn = tok();
                int ci = -1;
                for (int x = 0; x < NC; x++) if (COLS[x].t == ti && cn == COLS[x].name) ci = x;
                if (ci < 0) continue;
                adb::Column& c = col[ci];
                c.table = TNAMES[ti]; c.name = COLS[ci].name; c.kind = std::string(kind); c.n = t.rows;
                for (std::string_view w = tok(); !w.empty(); w = tok()) {
                    size_t eq = w.find('=');
                    if (eq == std::string_view::npos) continue;
                    std::string_view k = w.substr(0, eq), v = w.substr(eq + 1);
                    if (k == "enc") c.enc = v == "int" ? adb::Enc::Int : v == "char1" ? adb::Enc::Char1 : v == "dict" ? adb::Enc::Dict
                                           : v == "str" ? adb::Enc::Str : adb::Enc::FixStr;
                    else if (k == "width") c.width = (int)num(v);
                    else if (k == "n") c.n = num(v);
                    else if (k == "min") c.min = num(v);
                    else if (k == "max") c.max = num(v);
                    else if (k == "ndv") c.ndv = num(v);
                    else if (k == "sorted") c.sorted = num(v) == 1;
                    else if (k == "strict") c.strict = num(v) == 1;
                    else if (k == "zone") zone[ci] = num(v) == 1;
                }
                have[ci] = true;
            }
        }
        for (int x = 0; x < NT; x++) if (!tab[x].present) die("table missing in catalog:", TNAMES[x]);
    }
    // Map the files of column ci (idempotent). Main thread only, before the workers start.
    const adb::Column& use(int ci, bool want_zone = false) {
        if (!have[ci]) die("column missing in catalog:", COLS[ci].name);
        adb::Column* c = &col[ci];
        const Tab& t = tab[COLS[ci].t];
        std::string base = std::string(TNAMES[COLS[ci].t]) + "/" + COLS[ci].name;
        if (!mapped[ci]) {
            if (c->width <= 0 || c->n < 0) die("bad column record:", base);
            switch (c->enc) {
                case adb::Enc::Int: case adb::Enc::Char1: case adb::Enc::FixStr:
                    c->values = map(base + ".v", (size_t)c->n * (size_t)c->width); break;
                case adb::Enc::Dict: {
                    c->values = map(base + ".v", (size_t)c->n * (size_t)c->width);
                    auto d = (const uint32_t*)map(base + ".d", (size_t)-1);
                    c->dict_n = d[0]; c->dict_off = d + 1; c->dict_bytes = (const char*)(d + 2 + c->dict_n);
                    break;
                }
                case adb::Enc::Str:
                    c->offsets = map(base + ".o", (size_t)(c->n + 1) * (size_t)c->width);
                    c->values = map(base + ".v", (size_t)-1);
                    break;
            }
            mapped[ci] = true;
        }
        if (want_zone && zone[ci] && !c->zone && t.block > 0) {
            c->block_rows = t.block; c->nblocks = c->n == 0 ? 0 : (c->n + t.block - 1) / t.block;
            c->zone = (const int64_t*)map(base + ".z", (size_t)c->nblocks * 16);
        }
        return *c;
    }
};
Cat cat;

struct Acc { i64 sum; i64 cnt; };
struct Seg { int year; i64 lo, hi; };          // lineitem rows [lo,hi) all belong to orders of this year
struct Task { i64 lo, hi; int seg; };

const i64 PCH = 4096;      // part rows per phase-1 chunk (multiple of 64: a chunk owns whole bitmap words)
const i64 MORSEL = 16384;  // lineitem rows per phase-2 task
const int BATCH = 2048;    // rows per selection-vector batch
#ifndef LOOKAHEAD_N
#define LOOKAHEAD_N 24
#endif
const int LOOKAHEAD = LOOKAHEAD_N;  // selected rows of software-prefetch distance
#ifndef FPF
#define FPF 0
#endif

struct Ctx {
    // parameters
    const char* pat = nullptr; size_t m = 0; int T = 1;
    // phase 1: part scan
    const adb::Column* pname = nullptr; i64 nP = 0; u64* pbits = nullptr; std::vector<uint8_t> dictok;
    i64 pchunks = 0; std::atomic<i64> pnext{0}, pdone{0}, matches{0};
    bool candU = false; int shift = 0; const int32_t* pso = nullptr; std::atomic<int> unibad{0};
    // phase 2
    bool fast = false, gen = false;
    i64 nL = 0, nNat = 0, nPS = 0, nS = 0, nO = 0;
    const int32_t *l_psr = nullptr, *l_pr = nullptr, *l_sr = nullptr;      // fast path (int32 rowids)
    const int32_t* ep = nullptr; const int8_t* di = nullptr; const int16_t* qt = nullptr; const int32_t* sc = nullptr;
    const int32_t* ps_sr = nullptr;
    const adb::Column *epc = nullptr, *dic = nullptr, *qtc = nullptr, *scc = nullptr, *odc = nullptr;
    const adb::Column *c_lpr = nullptr, *c_lsr = nullptr, *c_lpsr = nullptr, *c_lor = nullptr, *c_snr = nullptr;  // general path
    std::vector<uint8_t> supnat;
    std::vector<Seg> segs; std::vector<Task> tasks; i64 ntask = 0; std::atomic<i64> tnext{0};
    std::atomic<int> active{0};      // threads that may still hold unmerged phase-2 results
    std::atomic<int> nomore{0};      // no work left: stop creating threads
    Acc* accmem = nullptr; size_t accstride = 0; std::atomic<int> slot{0};   // fast path: one accumulator block per thread
    // results
    std::mutex mu;
    std::unordered_map<u64, std::pair<i128, i64>> gmap;                  // general path: key = nation row * 16384 + year
};
Ctx g;

// ------------------------------------------------------------------------------------------------------------
// Phase 1: which part rows contain the pattern?
// ------------------------------------------------------------------------------------------------------------
template <class Off>
inline i64 find_row(const Off* off, i64 row, i64 r1, size_t p) {   // row with off[row] <= p < off[row+1]
    int steps = 0;
    while ((size_t)off[row + 1] <= p) {
        row++;
        if (++steps == 16) {
            const Off* it = std::upper_bound(off + row + 1, off + r1, p, [](size_t v, Off o) { return v < (size_t)o; });
            return (it - off) - 1;
        }
    }
    return row;
}

// Str column: the text of rows [r0,r1) is one contiguous byte range; search it once, map hits back to rows.
template <class Off>
i64 match_chunk_str(const char* text, const Off* off, i64 r0, i64 r1, const char* pat, size_t m, u64* bits) {
    size_t beg = (size_t)off[r0], end = (size_t)off[r1];
    if (end - beg < m) return 0;
    const size_t last = end - m;   // last candidate start position
    i64 cnt = 0, row = r0;
    size_t pos = beg;
#ifdef __AVX512BW__
    const __m512i vf = _mm512_set1_epi8(pat[0]), vl = _mm512_set1_epi8(pat[m - 1]);
    while (pos <= last) {
        size_t nvalid = last - pos + 1;
        u64 mk;
        if (nvalid >= 64) {
            __m512i a = _mm512_loadu_si512(text + pos), b = _mm512_loadu_si512(text + pos + m - 1);
            mk = _mm512_cmpeq_epi8_mask(a, vf) & _mm512_cmpeq_epi8_mask(b, vl);
        } else {
            __mmask64 k = ((u64)1 << nvalid) - 1;   // masked loads never touch bytes outside the text
            __m512i a = _mm512_maskz_loadu_epi8(k, text + pos), b = _mm512_maskz_loadu_epi8(k, text + pos + m - 1);
            mk = _mm512_mask_cmpeq_epi8_mask(k, a, vf) & _mm512_mask_cmpeq_epi8_mask(k, b, vl);
        }
        size_t next = pos + 64;
        while (mk) {
            unsigned j = (unsigned)__builtin_ctzll(mk);
            mk &= mk - 1;
            size_t p = pos + j;
            if (m > 2 && std::memcmp(text + p + 1, pat + 1, m - 2) != 0) continue;
            row = find_row(off, row, r1, p);
            size_t rend = (size_t)off[row + 1];
            if (p + m > rend) continue;                       // would straddle two rows
            bits[row >> 6] |= (u64)1 << (row & 63); cnt++;
            if (rend >= pos + 64) { next = rend; break; }     // skip the rest of this row
            mk &= ~(u64)0 << (rend - pos);
        }
        pos = next;
    }
#else
    while (pos <= last) {
        const void* h = memmem(text + pos, end - pos, pat, m);
        if (!h) break;
        size_t p = (size_t)((const char*)h - text);
        row = find_row(off, row, r1, p);
        size_t rend = (size_t)off[row + 1];
        if (p + m > rend) { pos = p + 1; continue; }
        bits[row >> 6] |= (u64)1 << (row & 63); cnt++;
        pos = rend;
    }
#endif
    return cnt;
}

i64 match_chunk(i64 r0, i64 r1) {
    const adb::Column& c = *g.pname;
    u64* bits = g.pbits;
    i64 cnt = 0;
    if (g.m == 0) {                                   // contains(x, '') is true
        for (i64 r = r0; r < r1; r++) bits[r >> 6] |= (u64)1 << (r & 63);
        return r1 - r0;
    }
#ifndef FORCE_GENERIC_MATCH
    if (c.enc == adb::Enc::Str && c.width == 4)
        return match_chunk_str((const char*)c.values, (const uint32_t*)c.offsets, r0, r1, g.pat, g.m, bits);
    if (c.enc == adb::Enc::Str && c.width == 8)
        return match_chunk_str((const char*)c.values, (const uint64_t*)c.offsets, r0, r1, g.pat, g.m, bits);
#endif
    if (c.enc == adb::Enc::Dict) {
        for (i64 r = r0; r < r1; r++) if (g.dictok[(size_t)c.get(r)]) { bits[r >> 6] |= (u64)1 << (r & 63); cnt++; }
        return cnt;
    }
    std::string_view pat(g.pat, g.m);                 // FixStr / Char1 / anything else: row at a time
    for (i64 r = r0; r < r1; r++) if (c.str(r).find(pat) != std::string_view::npos) { bits[r >> 6] |= (u64)1 << (r & 63); cnt++; }
    return cnt;
}

void phase1() {
    for (;;) {
        i64 ch = g.pnext.fetch_add(1, std::memory_order_relaxed);
        if (ch >= g.pchunks) break;
        i64 r0 = ch * PCH, r1 = std::min(g.nP, r0 + PCH);
        i64 cnt = match_chunk(r0, r1);
        if (g.candU) {                                // uniform fan-out check: ps_offsets[p] == p << shift
            const int32_t* o = g.pso; const int s = g.shift; uint32_t bad = 0;
            for (i64 p = r0; p <= r1; p++) bad |= (uint32_t)o[p] ^ ((uint32_t)p << s);
            if (bad) g.unibad.store(1, std::memory_order_relaxed);
        }
        if (cnt) g.matches.fetch_add(cnt, std::memory_order_relaxed);
        g.pdone.fetch_add(1, std::memory_order_release);
    }
    while (g.pdone.load(std::memory_order_acquire) < g.pchunks) _mm_pause();
}

// ------------------------------------------------------------------------------------------------------------
// Phase 2, fast path
// ------------------------------------------------------------------------------------------------------------
// sel[0..k) = positions j in [0,n) whose bitmap bit (f[j] >> s) is set. sel must have room for n + 16 entries.
inline int filter_batch(const int32_t* f, int n, const uint32_t* bm, int s, uint32_t* sel) {
    int k = 0, j = 0;
#if defined(__AVX512F__) && !defined(SCALAR_FILTER)
    const __m512i one = _mm512_set1_epi32(1), m31 = _mm512_set1_epi32(31), inc = _mm512_set1_epi32(16);
    __m512i jv = _mm512_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15);
    const __m128i sh = _mm_cvtsi32_si128(s);
    for (; j + 16 <= n; j += 16) {
        if (FPF) _mm_prefetch((const char*)(f + j) + FPF, _MM_HINT_T0);
        __m512i r = _mm512_srl_epi32(_mm512_loadu_si512(f + j), sh);
        __m512i w = _mm512_i32gather_epi32(_mm512_srli_epi32(r, 5), bm, 4);
        __mmask16 m = _mm512_test_epi32_mask(w, _mm512_sllv_epi32(one, _mm512_and_si512(r, m31)));
        _mm512_storeu_si512(sel + k, _mm512_maskz_compress_epi32(m, jv));   // register compress + plain store
        k += _mm_popcnt_u32(m);
        jv = _mm512_add_epi32(jv, inc);
    }
#endif
    for (; j < n; j++) {
        uint32_t r = (uint32_t)f[j] >> s;
        sel[k] = (uint32_t)j;
        k += (int)((bm[r >> 5] >> (r & 31)) & 1);
    }
    return k;
}

// U:   filter on l_partsupp_row >> shift (uniform fan-out verified); otherwise filter on l_partkey_row.
// PSR: supplier row taken from partsupp (ps_suppkey_row[psrow]); otherwise from l_suppkey_row.
// GEN: value columns have unusual widths -> read them with Column::get().
template <bool U, bool PSR, bool GEN>
void run_range(i64 lo, i64 hi, Acc* A) {
    const uint32_t* bm = (const uint32_t*)g.pbits;
    const int s = U ? g.shift : 0;
    const int32_t* fcol = U ? g.l_psr : g.l_pr;
    const uint8_t* supnat = g.supnat.data();
    uint32_t sel[BATCH + 16 + LOOKAHEAD];
    for (i64 i = lo; i < hi; i += BATCH) {
        int n = (int)std::min<i64>(BATCH, hi - i);
        int k = filter_batch(fcol + i, n, bm, s, sel);
        if (!k) continue;
        for (int x = 0; x < LOOKAHEAD; x++) sel[k + x] = sel[k - 1];   // lets the lookahead run without a bound check
        const int32_t* psr = g.l_psr + i;
        const int32_t* lsr = g.l_sr + i;
        if (GEN) {
            for (int t = 0; t < k; t++) {
                uint32_t j = sel[t];
                uint32_t r = (uint32_t)psr[j];
                uint32_t sup = PSR ? (uint32_t)g.ps_sr[r] : (uint32_t)lsr[j];
                unsigned nat = supnat[sup];
                i64 amt = g.epc->get(i + j) * (100 - g.dic->get(i + j)) - g.scc->get(r) * g.qtc->get(i + j);
                A[nat].sum += amt; A[nat].cnt++;
            }
            continue;
        }
        const int32_t* ep = g.ep + i; const int8_t* di = g.di + i; const int16_t* qt = g.qt + i;
        const int32_t* sc = g.sc; const int32_t* pssr = g.ps_sr;
        if (k * 4 < n) {
            // sparse batch: the value columns are not read sequentially -> prefetch every line LOOKAHEAD rows ahead
            for (int t = 0; t < k; t++) {
                uint32_t j2 = sel[t + LOOKAHEAD];
                uint32_t r2 = (uint32_t)psr[j2];
                _mm_prefetch((const char*)(sc + r2), _MM_HINT_T0);
                if (PSR) _mm_prefetch((const char*)(pssr + r2), _MM_HINT_T0); else _mm_prefetch((const char*)(lsr + j2), _MM_HINT_T0);
                _mm_prefetch((const char*)(ep + j2), _MM_HINT_T0);
                _mm_prefetch((const char*)(qt + j2), _MM_HINT_T0);
                _mm_prefetch((const char*)(di + j2), _MM_HINT_T0);
                uint32_t j = sel[t];
                uint32_t r = (uint32_t)psr[j];
                uint32_t sup = PSR ? (uint32_t)pssr[r] : (uint32_t)lsr[j];
                unsigned nat = supnat[sup];
                i64 amt = (i64)ep[j] * (100 - di[j]) - (i64)sc[r] * qt[j];
                A[nat].sum += amt; A[nat].cnt++;
            }
        } else {
            // dense batch: only the partsupp lookups are random
            for (int t = 0; t < k; t++) {
                uint32_t r2 = (uint32_t)psr[sel[t + LOOKAHEAD]];
                _mm_prefetch((const char*)(sc + r2), _MM_HINT_T0);
                if (PSR) _mm_prefetch((const char*)(pssr + r2), _MM_HINT_T0);
                uint32_t j = sel[t];
                uint32_t r = (uint32_t)psr[j];
                uint32_t sup = PSR ? (uint32_t)pssr[r] : (uint32_t)lsr[j];
                unsigned nat = supnat[sup];
                i64 amt = (i64)ep[j] * (100 - di[j]) - (i64)sc[r] * qt[j];
                A[nat].sum += amt; A[nat].cnt++;
            }
        }
    }
}

void phase2_fast(i64 matches) {
    const i64 ntask = g.ntask;
    g.active.fetch_add(1);
    if (g.tnext.load() >= ntask) { g.nomore.store(1, std::memory_order_relaxed); g.active.fetch_sub(1); return; }
    const bool U = g.candU && !g.unibad.load();
    // supplier via partsupp when the partsupp rows that can be hit are a small (cache-resident) set
    const double hot = std::min((double)g.nPS * 4.0, (double)matches * 64.0);
#ifdef FORCE_LROUTE
    const bool PSR = false;
#else
    const bool PSR = hot <= 16.0 * 1024 * 1024;
#endif
    PL_DECIDE("uniform_fanout.partsupp", U);
    pathlog::emit(PSR ? "plan.supplier_via_partsupp" : "plan.supplier_via_l_suppkey_row", "fast");
    const i64 nNat = g.nNat;
    Acc* acc = g.accmem + (size_t)g.slot.fetch_add(1) * g.accstride;   // this thread's private accumulators (zeroed)
    void (*fn)(i64, i64, Acc*);
    switch ((U ? 4 : 0) | (PSR ? 2 : 0) | (g.gen ? 1 : 0)) {
        case 0: fn = run_range<false, false, false>; break;
        case 1: fn = run_range<false, false, true>; break;
        case 2: fn = run_range<false, true, false>; break;
        case 3: fn = run_range<false, true, true>; break;
        case 4: fn = run_range<true, false, false>; break;
        case 5: fn = run_range<true, false, true>; break;
        case 6: fn = run_range<true, true, false>; break;
        default: fn = run_range<true, true, true>; break;
    }
    for (;;) {
        i64 t = g.tnext.fetch_add(1, std::memory_order_relaxed);
        if (t >= ntask) break;
        const Task& tk = g.tasks[(size_t)t];
        fn(tk.lo, tk.hi, acc + (size_t)tk.seg * nNat);
    }
    g.nomore.store(1, std::memory_order_relaxed);
    g.active.fetch_sub(1);
}

// ------------------------------------------------------------------------------------------------------------
// Phase 2, general path: no recorded fact needed (rowid columns hold -1 for unresolved references).
// ------------------------------------------------------------------------------------------------------------
void phase2_general() {
    const u64* bits = g.pbits;
    const i64 nblk = g.ntask;
    g.active.fetch_add(1);
    if (g.tnext.load() >= nblk) { g.nomore.store(1, std::memory_order_relaxed); g.active.fetch_sub(1); return; }
    std::unordered_map<u64, std::pair<i128, i64>> loc;
    for (;;) {
        i64 b = g.tnext.fetch_add(1, std::memory_order_relaxed);
        if (b >= nblk) break;
        i64 lo = b * MORSEL, hi = std::min(g.nL, lo + MORSEL);
        for (i64 i = lo; i < hi; i++) {
            i64 pr = g.c_lpr->get(i);
            if (pr < 0 || pr >= g.nP || !((bits[pr >> 6] >> (pr & 63)) & 1)) continue;
            i64 sr = g.c_lsr->get(i), psr = g.c_lpsr->get(i), orow = g.c_lor->get(i);
            if (sr < 0 || psr < 0 || orow < 0) continue;                       // unresolved reference: no join partner
            if (sr >= g.nS || psr >= g.nPS || orow >= g.nO) PL_REFUSE("verify.rowid_range"), violated("rowid out of range");
            i64 nr = g.c_snr->get(sr);
            if (nr < 0) continue;
            if (nr >= g.nNat) PL_REFUSE("verify.rowid_range"), violated("rowid out of range");
            int year = adb::year_of((int32_t)g.odc->get(orow));
            i128 amt = (i128)g.epc->get(i) * (100 - g.dic->get(i)) - (i128)g.scc->get(psr) * g.qtc->get(i);
            auto& e = loc[(u64)nr * 16384 + (u64)(year + 4096)];
            e.first += amt; e.second++;
        }
    }
    g.nomore.store(1, std::memory_order_relaxed);
    {
        std::lock_guard<std::mutex> lk(g.mu);
        for (auto& kv : loc) { auto& e = g.gmap[kv.first]; e.first += kv.second.first; e.second += kv.second.second; }
    }
    g.active.fetch_sub(1);
}

void worker() {
    phase1();
    i64 matches = g.matches.load();
    if (matches == 0) { g.nomore.store(1, std::memory_order_relaxed); return; }
    if (g.fast) phase2_fast(matches); else phase2_general();
}
void* thread_main(void*) { worker(); return nullptr; }
#ifdef STACK_REPORT
char* g_stacks = nullptr; size_t g_stk = 0;
#endif

// first row r of a sorted column with value >= v (zone map narrows the search to one block: fewer pages touched)
i64 lower_bound_sorted(const adb::Column& c, i64 v) {
    i64 a = 0, b = c.n;
    if (c.zone && c.nblocks > 0 && c.block_rows > 0) {
        i64 x = 0, y = c.nblocks;
        while (x < y) { i64 mid = (x + y) / 2; if (c.zone_max(mid) < v) x = mid + 1; else y = mid; }
        if (x == c.nblocks) return c.n;
        a = x * c.block_rows; b = std::min(c.n, a + c.block_rows);
    }
    while (a < b) { i64 mid = (a + b) / 2; if (c.get(mid) < v) a = mid + 1; else b = mid; }
    return a;
}

u128 absmax(const adb::Column& c) {
    u128 a = c.min < 0 ? (u128)(-(i128)c.min) : (u128)c.min, b = c.max < 0 ? (u128)(-(i128)c.max) : (u128)c.max;
    return a > b ? a : b;
}

void put_dec4(std::string& out, i128 v) {
    bool neg = v < 0;
    u128 u = neg ? (u128)(-(v + 1)) + 1 : (u128)v;
    u128 ip = u / 10000; unsigned fr = (unsigned)(u % 10000);
    char buf[64]; int n = 0;
    do { buf[n++] = (char)('0' + (int)(ip % 10)); ip /= 10; } while (ip != 0);
    if (neg) out.push_back('-');
    while (n) out.push_back(buf[--n]);
    out.push_back('.');
    out.push_back((char)('0' + fr / 1000)); out.push_back((char)('0' + fr / 100 % 10));
    out.push_back((char)('0' + fr / 10 % 10)); out.push_back((char)('0' + fr % 10));
}

struct Row { std::string_view name; int year; i128 sum; i64 cnt; };

}  // namespace

int main(int argc, char** argv) {
#ifdef TIMING
    T0 = now_ms();
#endif
    if (argc < 4) { std::fprintf(stderr, "usage: %s <store_dir> <num_threads> <substring>\n", argv[0]); return 2; }
    int T = std::atoi(argv[2]); if (T < 1) T = 1; if (T > 1024) T = 1024;
    g.T = T; g.pat = argv[3]; g.m = std::strlen(argv[3]);

    cat.load(argv[1]);
    TICK("catalog parsed");
    const Cat::Tab &P = cat.tab[T_PART], &PS = cat.tab[T_PARTSUPP], &S = cat.tab[T_SUPPLIER], &N = cat.tab[T_NATION],
                   &O = cat.tab[T_ORDERS], &L = cat.tab[T_LINEITEM];
    g.nP = P.rows; g.nL = L.rows; g.nNat = N.rows; g.nPS = PS.rows;
    const i64 nO = O.rows, nS = S.rows;
    g.nO = nO; g.nS = nS;

    std::string out;
    std::vector<Row> rows;
    if (g.nP > 0 && g.nL > 0) {
        // ---- phase 1 setup
        const adb::Column& pname = cat.use(C_P_NAME);
        g.pname = &pname;
        if (g.m) PL_DECIDE("enc.p_name", pname.enc == adb::Enc::Str || pname.enc == adb::Enc::Dict);
        if (pname.enc == adb::Enc::Dict)
            g.dictok = pname.dict_match([&](std::string_view s) { return s.find(std::string_view(g.pat, g.m)) != std::string_view::npos; });
        g.pchunks = (g.nP + PCH - 1) / PCH;
        g.pbits = (u64*)std::calloc((size_t)(g.nP / 64 + 2), 8);
        if (!g.pbits) die("out of memory");

        // ---- phase 2 setup: which path?
        const adb::Column &epc = cat.use(C_L_EP), &dic = cat.use(C_L_DISC), &qtc = cat.use(C_L_QTY), &scc = cat.use(C_PS_COST),
                          &odc = cat.use(C_O_DATE, /*want_zone=*/true);
        g.epc = &epc; g.dic = &dic; g.qtc = &qtc; g.scc = &scc; g.odc = &odc;
        auto int_col = [](const adb::Column& c) { return c.enc == adb::Enc::Int; };
        auto rowid32 = [](const adb::Column& c) { return c.enc == adb::Enc::Int && c.width == 4; };
        if (!(int_col(epc) && int_col(dic) && int_col(qtc) && int_col(scc) && int_col(odc))) die("numeric column with a non-integer encoding");
        bool fast = PL_DECIDE("fk_valid.l_partkey,l_suppkey", L.fact_true("fk_valid.l_partkey,l_suppkey")) && PL_DECIDE("fk_valid.l_partkey", L.fact_true("fk_valid.l_partkey")) &&
                    PL_DECIDE("fk_valid.l_suppkey", L.fact_true("fk_valid.l_suppkey")) && PL_DECIDE("fk_valid.l_orderkey", L.fact_true("fk_valid.l_orderkey")) &&
                    PL_DECIDE("fk_valid.ps_partkey", PS.fact_true("fk_valid.ps_partkey")) && PL_DECIDE("fk_valid.ps_suppkey", PS.fact_true("fk_valid.ps_suppkey")) &&
                    PL_DECIDE("fk_valid.s_nationkey", S.fact_true("fk_valid.s_nationkey")) && PL_DECIDE("li_offsets", O.fact_true("li_offsets")) && PL_DECIDE("clustered_by_order", L.fact_true("clustered_by_order")) &&
                    PL_DECIDE("sorted.o_orderdate", odc.sorted) && PL_CHECK("format.li_offsets_present", cat.have[C_O_LIOFF]) &&
                    PL_DECIDE("rows.domain_limits", g.nNat >= 1 && g.nNat <= 256 && nO > 0 && nS > 0 && g.nPS > 0 &&
                    g.nPS < ((i64)1 << 31) && g.nP < ((i64)1 << 31) && nS < ((i64)1 << 31));
        if (fast) {   // exact int64 arithmetic possible? (bounds from the recorded exact min/max of the columns)
            i64 d1 = 100 - dic.min, d2 = 100 - dic.max;
            u128 f1 = (u128)std::max(d1 < 0 ? -d1 : d1, d2 < 0 ? -d2 : d2);
            const u128 lim = (u128)1 << 62, big = (u128)1 << 50;
            u128 a = absmax(epc), b = absmax(scc), c = absmax(qtc);
            if (a >= big || b >= big || c >= big || f1 >= big) fast = false;
            else { u128 B = a * f1 + b * c; if (B >= lim || B * (u128)g.nL >= lim) fast = false; }
            PL_DECIDE("minmax.arith_bound", fast);
        }
        if (fast) {
            const adb::Column &lpsr = cat.use(C_L_PSROW), &lpr = cat.use(C_L_PARTROW), &lsr = cat.use(C_L_SUPROW),
                              &pssr = cat.use(C_PS_SUPROW), &snr = cat.use(C_S_NATROW), &lio = cat.use(C_O_LIOFF);
            auto in_range = [](const adb::Column& c, i64 rows) { return c.min >= 0 && c.max < rows; };   // recorded exact min/max
            if (PL_CHECK("format.rowid_int32", rowid32(lpsr) && rowid32(lpr) && rowid32(lsr) && rowid32(pssr) && rowid32(snr) && rowid32(lio) && lio.n == nO + 1))
                PL_DECIDE("minmax.rowid_range", in_range(lpsr, g.nPS) && in_range(lpr, g.nP) && in_range(lsr, nS) && in_range(pssr, nS) && in_range(snr, g.nNat));
            if (!(rowid32(lpsr) && rowid32(lpr) && rowid32(lsr) && rowid32(pssr) && rowid32(snr) && rowid32(lio) && lio.n == nO + 1 &&
                  in_range(lpsr, g.nPS) && in_range(lpr, g.nP) && in_range(lsr, nS) && in_range(pssr, nS) && in_range(snr, g.nNat)))
                fast = false;
            else {
                g.l_psr = lpsr.data<int32_t>(); g.l_pr = lpr.data<int32_t>(); g.l_sr = lsr.data<int32_t>();
                g.ps_sr = pssr.data<int32_t>();
                const int32_t* off = lio.data<int32_t>();
                if (!PL_CHECK("format.li_offsets_cover", !(off[0] != 0 || off[nO] != g.nL))) fast = false;
                else {
                    // year segments: orders are sorted by date, lineitem follows orders' order
                    PL_DECIDE("zone.o_orderdate", odc.zone != nullptr && odc.nblocks > 0 && odc.block_rows > 0);
                    i64 a = 0;
                    while (a < nO) {
                        int y = adb::year_of((int32_t)odc.get(a));
                        i64 b = lower_bound_sorted(odc, (i64)adb::days_from_civil(y + 1, 1, 1));
                        if (b <= a || b > nO) PL_REFUSE("verify.sorted.o_orderdate"), violated("o_orderdate is not sorted as recorded");
                        i64 lo = off[a], hi = off[b];
                        if (lo > hi || lo < 0 || hi > g.nL) PL_REFUSE("verify.li_offsets"), violated("li_offsets is not a non-decreasing CSR array");
                        if (lo < hi) g.segs.push_back(Seg{y, lo, hi});
                        a = b;
                    }
                    for (size_t sgi = 0; sgi < g.segs.size(); sgi++)
                        for (i64 lo = g.segs[sgi].lo; lo < g.segs[sgi].hi; lo += MORSEL)
                            g.tasks.push_back(Task{lo, std::min(g.segs[sgi].hi, lo + MORSEL), (int)sgi});
                    g.ntask = (i64)g.tasks.size();
                    // supplier row -> nation row (narrow copy)
                    const int32_t* sn = snr.data<int32_t>();
                    g.supnat.resize((size_t)nS + 8);
                    for (i64 r = 0; r < nS; r++) g.supnat[(size_t)r] = (uint8_t)sn[r];
                    g.accstride = (g.segs.size() * (size_t)g.nNat + 7) / 8 * 8 + 8;       // padded: no false sharing
                    g.accmem = (Acc*)std::calloc((size_t)T * g.accstride, sizeof(Acc));
                    if (!g.accmem) die("out of memory");
                    // typed value columns (TPC-H widths) or generic get()
                    if (epc.width == 4 && dic.width == 1 && qtc.width == 2 && scc.width == 4) {
                        g.ep = epc.data<int32_t>(); g.di = dic.data<int8_t>(); g.qt = qtc.data<int16_t>(); g.sc = scc.data<int32_t>();
                    } else g.gen = true;
                    PL_DECIDE("col_widths", !g.gen);
                    // uniform partsupp fan-out candidate: nPS == nP << s and ps_offsets recorded
                    if (PL_DECIDE("ps_offsets", P.fact_true("ps_offsets") && cat.have[C_P_PSOFF])) {
                        int s = 0;
                        while (s < 20 && (g.nP << s) < g.nPS) s++;
                        const adb::Column& pso = cat.use(C_P_PSOFF);
                        if ((g.nP << s) == g.nPS && rowid32(pso) && pso.n == g.nP + 1) { g.candU = true; g.shift = s; g.pso = pso.data<int32_t>(); }
                    }
                }
            }
        }
#ifdef FORCE_GENERAL
        fast = false;
#endif
#ifdef FORCE_GEN
        g.gen = true;
#endif
#ifdef FORCE_NOU
        g.candU = false;
#endif
        g.fast = fast;
        if (!fast) {
            g.candU = false;
            PL_GENERAL("plan.general_path");
            g.c_lpr = &cat.use(C_L_PARTROW); g.c_lsr = &cat.use(C_L_SUPROW); g.c_lpsr = &cat.use(C_L_PSROW);
            g.c_lor = &cat.use(C_L_ORDROW); g.c_snr = &cat.use(C_S_NATROW);
            if (!(int_col(*g.c_lpr) && int_col(*g.c_lsr) && int_col(*g.c_lpsr) && int_col(*g.c_lor) && int_col(*g.c_snr)))
                die("rowid column with a non-integer encoding");
            g.ntask = (g.nL + MORSEL - 1) / MORSEL;
        }
        const adb::Column& nname = cat.use(C_N_NAME);
        TICK("setup done");

        // ---- run: detached workers on preallocated stacks, created only while work is left; main works too
        if (T > 1) {
#ifndef STACK_KB
#define STACK_KB 1024
#endif
            const size_t STK = (size_t)STACK_KB * 1024;   // per-thread stack; workers use a few KB (no recursion, no alloca)
#ifdef NO_USER_STACK
            char* stacks = (char*)MAP_FAILED;
#else
            char* stacks = (char*)mmap(nullptr, STK * (size_t)(T - 1), PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
#endif
            pthread_attr_t at;
            pthread_attr_init(&at);
            pthread_attr_setdetachstate(&at, PTHREAD_CREATE_DETACHED);
            for (int t = 1; t < T; t++) {
                if (g.nomore.load(std::memory_order_relaxed)) break;
                if (stacks != MAP_FAILED) pthread_attr_setstack(&at, stacks + STK * (size_t)(t - 1), STK);
#ifdef STACK_REPORT
                if (stacks != MAP_FAILED) { g_stacks = stacks; g_stk = STK; }
#endif
                pthread_t id;
                if (pthread_create(&id, &at, thread_main, nullptr) != 0) break;   // fewer threads is still correct
            }
        }
        TICK("threads created");
        worker();
        while (g.active.load() != 0) _mm_pause();
        TICK("workers done");
#ifdef STACK_REPORT
        if (g_stacks) {
            size_t worst = 0;
            for (int t = 0; t < T - 1; t++) {
                unsigned char vec[4096]; size_t pages = g_stk / 4096, res = 0;
                if (pages <= sizeof vec && mincore(g_stacks + g_stk * (size_t)t, g_stk, vec) == 0) for (size_t x = 0; x < pages; x++) res += vec[x] & 1;
                worst = std::max(worst, res);
            }
            std::fprintf(stderr, "max resident stack pages per worker: %zu (%zu KB of %zu KB)\n", worst, worst * 4, g_stk / 1024);
        }
#endif

        // ---- collect groups
        if (fast) {
            const int used = std::min(T, g.slot.load());
            for (size_t sgi = 0; sgi < g.segs.size(); sgi++)
                for (i64 nr = 0; nr < g.nNat; nr++) {
                    size_t x = sgi * (size_t)g.nNat + (size_t)nr;
                    i128 sum = 0; i64 cnt = 0;
                    for (int th = 0; th < used; th++) { const Acc& a = g.accmem[(size_t)th * g.accstride + x]; sum += a.sum; cnt += a.cnt; }
                    if (cnt) rows.push_back(Row{nname.str(nr), g.segs[sgi].year, sum, cnt});
                }
        } else {
            std::lock_guard<std::mutex> lk(g.mu);
            for (auto& kv : g.gmap) {
                i64 nr = (i64)(kv.first / 16384); int year = (int)(kv.first % 16384) - 4096;
                if (nr >= g.nNat) PL_REFUSE("verify.rowid_range"), violated("nation row out of range");
                rows.push_back(Row{nname.str(nr), year, kv.second.first, kv.second.second});
            }
        }
        std::sort(rows.begin(), rows.end(), [](const Row& a, const Row& b) {
            if (a.name != b.name) return a.name < b.name;
            return a.year > b.year;
        });
        // nations sharing a name form one group (GROUP BY n_name)
        for (size_t x = 0; x < rows.size();) {
            size_t y = x + 1; i128 sum = rows[x].sum;
            while (y < rows.size() && rows[y].name == rows[x].name && rows[y].year == rows[x].year) sum += rows[y++].sum;
            out.append(rows[x].name.data(), rows[x].name.size());
            out.push_back('|');
            out += std::to_string(rows[x].year);
            out.push_back('|');
            put_dec4(out, sum);
            out.push_back('\n');
            x = y;
        }
    }
    size_t w = 0;
    while (w < out.size()) {
        ssize_t r = ::write(1, out.data() + w, out.size() - w);
        if (r <= 0) _exit(1);
        w += (size_t)r;
    }
    TICK("output written");
    _exit(0);
}
