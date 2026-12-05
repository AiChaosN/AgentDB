// q01.cpp -- AgentDB round 4 / P1: specialised program for template q01
//
//   SELECT l_returnflag, l_linestatus, sum(l_quantity), sum(l_extendedprice),
//          sum(l_extendedprice*(1-l_discount)), sum(l_extendedprice*(1-l_discount)*(1+l_tax)),
//          avg(l_quantity), avg(l_extendedprice), avg(l_discount), count(*)
//   FROM lineitem WHERE l_shipdate <= CAST($1 AS DATE)
//   GROUP BY l_returnflag, l_linestatus ORDER BY l_returnflag, l_linestatus;
//
// Usage: ./q01 <store_dir> <num_threads> <cutoff YYYY-MM-DD>
//
// The store is read through a minimal reader of catalog.txt (grammar of CATALOG.md section 7, same semantics as
// store.h) that opens only the seven lineitem columns this query needs (store.h maps ~150 files).
//
// Plan (see REPORT.md):
//   * morsels = zone-map blocks of lineitem; l_shipdate zone map -> skip / full (no filter, l_shipdate not read) /
//     partial (row filter);
//   * l_returnflag / l_linestatus zone maps -> blocks with one single group need neither column;
//   * AVX-512 kernels on the narrow arrays with all accumulators in registers (1 group; <= 2 groups; <= 4 groups;
//     any number of groups), exact integer arithmetic, 128-bit totals;
//   * a scalar __int128 path for every store whose widths / value ranges do not satisfy the fast-path conditions;
//   * threads are created as a tree on preallocated stacks and are never joined.
// Macros FORCE_GENERAL, TEST_*, TIMING are development switches only (see REPORT.md); build.sh sets none of them.
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

#include <fcntl.h>
#include <pthread.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#if defined(__AVX512F__) && defined(__AVX512BW__) && defined(__AVX512VL__) && defined(__AVX512DQ__) && !defined(FORCE_GENERAL)
#include <immintrin.h>
#define HAVE_FAST 1
#else
#define HAVE_FAST 0
#endif

typedef __int128 i128;
typedef unsigned __int128 u128;
#include "../../pathlog.h"   // [pathlog] instrumentation: PATH lines on stderr

#ifdef TIMING
#include <time.h>
static double now_ms() { timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec * 1e3 + t.tv_nsec / 1e6; }
static double g_t0;
#define TMARK(label) fprintf(stderr, "%-12s %8.3f ms\n", label, now_ms() - g_t0)
#else
#define TMARK(label) ((void)0)
#endif

[[noreturn]] static void violated(const char* what) {
    fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    _exit(3);
}
[[noreturn]] static void fatal(const char* what, const char* arg = "") {
    fprintf(stderr, "q01: %s%s\n", what, arg);
    _exit(2);
}

// ---------------------------------------------------------------------------------------------------------------
// Dates
// ---------------------------------------------------------------------------------------------------------------
static int64_t days_from_civil(int64_t y, unsigned m, unsigned d) {
    y -= m <= 2;
    const int64_t era = (y >= 0 ? y : y - 399) / 400;
    const unsigned yoe = (unsigned)(y - era * 400);
    const unsigned doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
    const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    return era * 146097 + (int64_t)doe - 719468;
}
// Parses [spaces] Y+ - M{1,2} - D{1,2} [spaces]; validates the calendar date.
static bool parse_date(const char* s, int64_t* out) {
    while (*s == ' ' || *s == '\t') s++;
    int64_t y = 0; int nd = 0;
    while (*s >= '0' && *s <= '9') { y = y * 10 + (*s - '0'); s++; if (++nd > 7) return false; }
    if (nd == 0 || *s != '-') return false;
    s++;
    unsigned m = 0; nd = 0;
    while (*s >= '0' && *s <= '9') { m = m * 10 + (unsigned)(*s - '0'); s++; if (++nd > 2) return false; }
    if (nd == 0 || *s != '-') return false;
    s++;
    unsigned d = 0; nd = 0;
    while (*s >= '0' && *s <= '9') { d = d * 10 + (unsigned)(*s - '0'); s++; if (++nd > 2) return false; }
    if (nd == 0) return false;
    while (*s == ' ' || *s == '\t') s++;
    if (*s) return false;
    if (m < 1 || m > 12 || d < 1) return false;
    static const unsigned dim[12] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    const bool leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    if (d > dim[m - 1] + ((m == 2 && leap) ? 1u : 0u)) return false;
    *out = days_from_civil(y, m, d);
    return true;
}

// ---------------------------------------------------------------------------------------------------------------
// Minimal store reader (catalog.txt grammar: CATALOG.md section 7)
// ---------------------------------------------------------------------------------------------------------------
struct Col {
    const char* name = "";
    bool found = false;
    std::string sql, enc;
    int width = 0;
    int64_t n = -1;
    bool has_min = false, has_max = false;
    int64_t min = 0, max = 0;
    bool zone = false;
    int scale = 0;
    bool is_char = false;
    const uint8_t* v = nullptr;   // mapped values (<table>/<column>.v, file size checked == n*width)
    const int64_t* z = nullptr;   // zone map (min,max) pairs, or nullptr
    std::vector<int64_t> zbuf;
    inline int64_t get(int64_t i) const {   // enc=int: signed; enc=char1: unsigned byte
        switch (width) {
            case 1: return is_char ? (int64_t)v[i] : (int64_t)((const int8_t*)v)[i];
            case 2: return ((const int16_t*)v)[i];
            case 4: return ((const int32_t*)v)[i];
            default: return ((const int64_t*)v)[i];
        }
    }
};

static void read_full(int fd, void* buf, size_t len, off_t off) {
    char* p = (char*)buf;
    while (len) {
        ssize_t r = pread(fd, p, len, off);
        if (r < 0 && errno == EINTR) continue;
        if (r <= 0) fatal("pread failed or file truncated");
        p += r; len -= (size_t)r; off += r;
    }
}
static int open_checked(const std::string& path, size_t expect) {   // returns an fd; the file has exactly `expect` bytes
    int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) fatal("cannot open ", path.c_str());
    struct stat st;
    if (fstat(fd, &st) != 0) fatal("cannot stat ", path.c_str());
    if ((size_t)st.st_size != expect) {
        fprintf(stderr, "q01: %s has size %zu, expected %zu\n", path.c_str(), (size_t)st.st_size, expect);
        _exit(2);
    }
    return fd;
}

// Column pointers used by the vector kernels, indexed by absolute row number.
struct Ptrs {
    const int16_t* q; const int32_t* e; const int8_t* d; const int8_t* t;
    const uint8_t* rf; const uint8_t* ls; const int16_t* sd16; const int32_t* sd32;
};

struct TS;
struct Ctx {
    int64_t n = 0, B = 0, nblocks = 0;
    int64_t cutoff = 0;
    Col sd, qty, ep, disc, tax, rf, ls;
    Col* cols[7] = {&sd, &qty, &ep, &disc, &tax, &rf, &ls};
    bool fast = false;
    Ptrs gp{};                          // typed views of the mapped columns (fast path)
    // work list: (block << 1) | needs_row_filter
    std::vector<uint64_t> work;
    std::atomic<int64_t> next{0};
    // threads
    int nthr = 1;
    TS** ts = nullptr;
    pthread_t* th = nullptr;
    char* arena = nullptr;                 // worker stacks
    std::atomic<int64_t> completed{0};     // work items fully processed
    pthread_mutex_t mu = PTHREAD_MUTEX_INITIALIZER;
    pthread_cond_t cv = PTHREAD_COND_INITIALIZER;
};

static void load_catalog(const std::string& dir, Ctx& c) {
    std::string path = dir + "/catalog.txt";
    int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) fatal("cannot open ", path.c_str());
    std::string text;
    {
        struct stat st;
        if (fstat(fd, &st) == 0 && st.st_size > 0) text.reserve((size_t)st.st_size + 1);
        char buf[65536];
        for (;;) {
            ssize_t r = ::read(fd, buf, sizeof buf);
            if (r < 0 && errno == EINTR) continue;
            if (r < 0) fatal("cannot read ", path.c_str());
            if (r == 0) break;
            text.append(buf, (size_t)r);
        }
        ::close(fd);
    }
    static const char* names[7] = {"l_shipdate", "l_quantity", "l_extendedprice", "l_discount", "l_tax", "l_returnflag", "l_linestatus"};
    for (int i = 0; i < 7; i++) c.cols[i]->name = names[i];
    bool have_table = false, format_ok = false;
    size_t pos = 0;
    std::vector<std::pair<const char*, size_t>> w;   // tokens of the current line
    while (pos < text.size()) {
        size_t eol = text.find('\n', pos);
        if (eol == std::string::npos) eol = text.size();
        const char* L = text.data() + pos; size_t len = eol - pos;
        pos = eol + 1;
        if (len == 0 || L[0] == '#') continue;
        w.clear();
        for (size_t i = 0; i < len;) {
            while (i < len && (L[i] == ' ' || L[i] == '\t')) i++;
            size_t j = i;
            while (j < len && L[j] != ' ' && L[j] != '\t') j++;
            if (j > i) w.push_back({L + i, j - i});
            i = j;
        }
        if (w.empty()) continue;
        auto tok_is = [&](size_t k, const char* s) { size_t sl = strlen(s); return k < w.size() && w[k].second == sl && memcmp(w[k].first, s, sl) == 0; };
        // key=value of token k: returns true and sets val if the key matches
        auto kv = [&](size_t k, const char* key, std::string& val) {
            size_t kl = strlen(key);
            if (w[k].second > kl && memcmp(w[k].first, key, kl) == 0 && w[k].first[kl] == '=') { val.assign(w[k].first + kl + 1, w[k].second - kl - 1); return true; }
            return false;
        };
        std::string val;
        if (tok_is(0, "store")) {
            for (size_t k = 1; k < w.size(); k++) if (kv(k, "format", val) && val == "adb1") format_ok = true;
            continue;
        }
        if (!tok_is(1, "lineitem")) continue;
        if (tok_is(0, "table")) {
            have_table = true;
            for (size_t k = 2; k < w.size(); k++) {
                if (kv(k, "rows", val)) c.n = strtoll(val.c_str(), nullptr, 10);
                else if (kv(k, "block", val)) c.B = strtoll(val.c_str(), nullptr, 10);
            }
            continue;
        }
        if (!tok_is(0, "col")) continue;
        for (int ci = 0; ci < 7; ci++) {
            if (!tok_is(2, names[ci])) continue;
            Col& col = *c.cols[ci];
            col.found = true;
            col.n = c.n;
            for (size_t k = 3; k < w.size(); k++) {
                if (kv(k, "sql", val)) col.sql = val;
                else if (kv(k, "enc", val)) col.enc = val;
                else if (kv(k, "width", val)) col.width = atoi(val.c_str());
                else if (kv(k, "n", val)) col.n = strtoll(val.c_str(), nullptr, 10);
                else if (kv(k, "min", val)) { col.min = strtoll(val.c_str(), nullptr, 10); col.has_min = true; }
                else if (kv(k, "max", val)) { col.max = strtoll(val.c_str(), nullptr, 10); col.has_max = true; }
                else if (kv(k, "zone", val)) col.zone = (val == "1");
                else if (kv(k, "scale", val)) col.scale = atoi(val.c_str());
            }
        }
    }
    if (!format_ok) PL_REFUSE("format.store_adb1"), violated("catalog.txt: store format is not adb1");
    if (!have_table) PL_REFUSE("format.table_line"), violated("catalog.txt: no table lineitem");
    if (c.n < 0) PL_REFUSE("format.table_line"), violated("catalog.txt: lineitem rows < 0");
    for (int i = 0; i < 7; i++) {
        Col& col = *c.cols[i];
        if (!col.found) PL_REFUSE("format.column_missing"), violated("catalog.txt: a required lineitem column is missing");
        if (col.n != c.n) PL_REFUSE("format.column_rows"), violated("a lineitem column is not row-aligned (n != rows)");
        const bool want_char = i >= 5;
        if (want_char) {
            if (col.enc != "char1" || col.width != 1) PL_REFUSE("enc.flags_char1"), violated("l_returnflag/l_linestatus is not enc=char1 width=1");
            col.is_char = true;
        } else {
            if (col.enc != "int" || !(col.width == 1 || col.width == 2 || col.width == 4 || col.width == 8))
                PL_REFUSE("format.numeric_enc_int"), violated("a numeric/date column is not enc=int with width 1/2/4/8");
            if (i == 0) { if (col.sql != "DATE") PL_REFUSE("format.sql_type"), violated("l_shipdate is not sql=DATE"); }
            else if (col.sql != "DECIMAL" || col.scale != 2) PL_REFUSE("format.sql_type"), violated("a decimal column is not sql=DECIMAL scale=2");
        }
    }
    if (c.n == 0) return;
    if (c.B <= 0) PL_REFUSE("format.block_rows"), violated("catalog.txt: lineitem block size <= 0");
    c.nblocks = (c.n + c.B - 1) / c.B;
    std::string base = dir + "/lineitem/";
    for (int i = 0; i < 7; i++) {
        Col& col = *c.cols[i];
        {   // values: mapped read-only, pages are faulted in lazily by the threads that scan them
            const size_t bytes = (size_t)col.n * (size_t)col.width;
            int vfd = open_checked(base + col.name + ".v", bytes);
            void* p = mmap(nullptr, bytes, PROT_READ, MAP_SHARED, vfd, 0);
            ::close(vfd);
            if (p == MAP_FAILED) fatal("mmap failed for lineitem.", col.name);
            col.v = (const uint8_t*)p;
        }
        // zone maps are only used for l_shipdate, l_returnflag, l_linestatus; they are small: read them
        if (col.zone && (i == 0 || i >= 5)) {
            int zfd = open_checked(base + col.name + ".z", (size_t)c.nblocks * 16);
            col.zbuf.resize((size_t)c.nblocks * 2);
            read_full(zfd, col.zbuf.data(), (size_t)c.nblocks * 16, 0);
            ::close(zfd);
            col.z = col.zbuf.data();
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------
// Aggregation state
// ---------------------------------------------------------------------------------------------------------------
struct GAcc {
    i128 sq = 0, sep = 0, sdp = 0, sch = 0, sd = 0;   // hundredths, hundredths, 1e-4, 1e-6, hundredths
    int64_t cnt = 0;
};

// Scheduling constants (performance only, no effect on the result):
#ifndef CLAIM
#define CLAIM 4              // consecutive blocks a thread claims at a time (fewer page-table collisions than 1)
#endif
#ifndef THREAD_FACTOR
#define THREAD_FACTOR 1.0    // threads used = min(num_threads, THREAD_FACTOR * sqrt(blocks to scan)), see main
#endif
enum : size_t { CH = 16384,                      // max rows per vector-kernel call (bounds the 64-bit lane sums)
                STACK_BYTES = 256 * 1024 };      // worker stack (the kernels need a few KB)

struct alignas(64) TS {
    std::vector<uint16_t> keys;   // key = returnflag byte | linestatus byte << 8
    std::vector<GAcc> accs;
    int32_t* slot = nullptr;      // key -> index+1, only built when there are many groups
    bool ovf = false;
    Ctx* ctx = nullptr;
    int idx = 0, end = 0;         // this thread's index; it creates the threads idx+1 .. end-1 (as a tree)
#ifdef TIMING
    double t_start = 0, t_work = 0, t_end = 0; int items = 0;
#endif
    inline GAcc& get(uint16_t key) {
        if (slot) {
            int32_t s = slot[key];
            if (s) return accs[(size_t)s - 1];
        } else {
            for (size_t i = 0; i < keys.size(); i++) if (keys[i] == key) return accs[i];
        }
        keys.push_back(key);
        accs.emplace_back();
        if (slot) slot[key] = (int32_t)keys.size();
        else if (keys.size() > 12) {
            slot = (int32_t*)calloc(65536, sizeof(int32_t));
            if (!slot) fatal("out of memory");
            for (size_t i = 0; i < keys.size(); i++) slot[keys[i]] = (int32_t)(i + 1);
        }
        return accs.back();
    }
};

// Scalar, fully general kernel on the mapped columns: any width, any value range, exact 128-bit arithmetic with
// overflow detection.
static inline void scalar_row(TS& ts, const Ctx& c, int64_t i) {
    const uint16_t key = (uint16_t)(c.rf.v[i] | (c.ls.v[i] << 8));
    GAcc& a = ts.get(key);
    const int64_t q = c.qty.get(i), e = c.ep.get(i), d = c.disc.get(i), t = c.tax.get(i);
    const i128 dp = (i128)e * ((i128)100 - (i128)d);   // |e| <= 2^63, |100-d| <= 2^63+100  ->  < 2^127
    i128 ch;
    if (__builtin_mul_overflow(dp, (i128)100 + (i128)t, &ch)) ts.ovf = true;
    a.sq += q; a.sep += e; a.sd += d;                  // < 2^63 * rows: cannot overflow 128 bits
    if (__builtin_add_overflow(a.sdp, dp, &a.sdp)) ts.ovf = true;
    if (__builtin_add_overflow(a.sch, ch, &a.sch)) ts.ovf = true;
    a.cnt++;
}
static void scalar_range(TS& ts, const Ctx& c, int64_t r0, int64_t r1, bool filter) {
    if (filter) {
        for (int64_t i = r0; i < r1; i++) if (c.sd.get(i) <= c.cutoff) scalar_row(ts, c, i);
    } else {
        for (int64_t i = r0; i < r1; i++) scalar_row(ts, c, i);
    }
}

#if HAVE_FAST
// Fast-path preconditions (checked in main from the catalog's per-store min/max facts):
//   l_quantity      int16, min >= 0
//   l_extendedprice int32, min >= 0, max*100 < 2^32
//   l_discount      int8,  0 <= min, max <= 100
//   l_tax           int8,  min >= 0
// => ep*(100-disc) < 2^32 and ep*(100-disc)*(100+tax) < 2^40; a 64-bit lane receives at most CH/8 = 2048 values per
//    call (callers pass at most CH rows), so no lane can overflow; totals are kept in 128 bits.
static inline uint64_t hsum(__m512i v) { return (uint64_t)_mm512_reduce_add_epi64(v); }

// Unfiltered, single-group kernel over n rows (n multiple of 8). out = {sum qty, sum ep, sum dp, sum ch, sum disc}.
static inline void kernel_plain(const int16_t* q, const int32_t* e, const int8_t* d, const int8_t* t, int64_t n, uint64_t out[5]) {
    const __m512i c100 = _mm512_set1_epi64(100);
    __m512i sq = _mm512_setzero_si512(), se = sq, sdp = sq, sch = sq, sdd = sq;
    __m512i sq2 = sq, se2 = sq, sdp2 = sq, sch2 = sq, sdd2 = sq;
    int64_t i = 0;
    for (; i + 16 <= n; i += 16) {
        __m512i ve = _mm512_cvtepu32_epi64(_mm256_loadu_si256((const __m256i*)(e + i)));
        __m512i vd = _mm512_cvtepu8_epi64(_mm_loadl_epi64((const __m128i*)(d + i)));
        __m512i vt = _mm512_cvtepu8_epi64(_mm_loadl_epi64((const __m128i*)(t + i)));
        __m512i vq = _mm512_cvtepu16_epi64(_mm_loadu_si128((const __m128i*)(q + i)));
        __m512i dp = _mm512_mul_epu32(ve, _mm512_sub_epi64(c100, vd));
        __m512i ch = _mm512_mul_epu32(dp, _mm512_add_epi64(c100, vt));
        sq = _mm512_add_epi64(sq, vq); se = _mm512_add_epi64(se, ve); sdp = _mm512_add_epi64(sdp, dp);
        sch = _mm512_add_epi64(sch, ch); sdd = _mm512_add_epi64(sdd, vd);
        __m512i ve2 = _mm512_cvtepu32_epi64(_mm256_loadu_si256((const __m256i*)(e + i + 8)));
        __m512i vd2 = _mm512_cvtepu8_epi64(_mm_loadl_epi64((const __m128i*)(d + i + 8)));
        __m512i vt2 = _mm512_cvtepu8_epi64(_mm_loadl_epi64((const __m128i*)(t + i + 8)));
        __m512i vq2 = _mm512_cvtepu16_epi64(_mm_loadu_si128((const __m128i*)(q + i + 8)));
        __m512i dp2 = _mm512_mul_epu32(ve2, _mm512_sub_epi64(c100, vd2));
        __m512i ch2 = _mm512_mul_epu32(dp2, _mm512_add_epi64(c100, vt2));
        sq2 = _mm512_add_epi64(sq2, vq2); se2 = _mm512_add_epi64(se2, ve2); sdp2 = _mm512_add_epi64(sdp2, dp2);
        sch2 = _mm512_add_epi64(sch2, ch2); sdd2 = _mm512_add_epi64(sdd2, vd2);
    }
    for (; i + 8 <= n; i += 8) {
        __m512i ve = _mm512_cvtepu32_epi64(_mm256_loadu_si256((const __m256i*)(e + i)));
        __m512i vd = _mm512_cvtepu8_epi64(_mm_loadl_epi64((const __m128i*)(d + i)));
        __m512i vt = _mm512_cvtepu8_epi64(_mm_loadl_epi64((const __m128i*)(t + i)));
        __m512i vq = _mm512_cvtepu16_epi64(_mm_loadu_si128((const __m128i*)(q + i)));
        __m512i dp = _mm512_mul_epu32(ve, _mm512_sub_epi64(c100, vd));
        __m512i ch = _mm512_mul_epu32(dp, _mm512_add_epi64(c100, vt));
        sq = _mm512_add_epi64(sq, vq); se = _mm512_add_epi64(se, ve); sdp = _mm512_add_epi64(sdp, dp);
        sch = _mm512_add_epi64(sch, ch); sdd = _mm512_add_epi64(sdd, vd);
    }
    out[0] = hsum(_mm512_add_epi64(sq, sq2)); out[1] = hsum(_mm512_add_epi64(se, se2));
    out[2] = hsum(_mm512_add_epi64(sdp, sdp2)); out[3] = hsum(_mm512_add_epi64(sch, sch2));
    out[4] = hsum(_mm512_add_epi64(sdd, sdd2));
}

// General vector kernel: optional row filter l_shipdate <= cutoff, any number of groups (the groups present in the
// range are discovered on the fly; more than MAXG distinct groups in one range -> scalar kernel for the rest).
// rfc / lsc: the constant byte of l_returnflag / l_linestatus in this range if known from the zone map, else -1.
// At most CH rows per call.
template <int SDW>
static void kernel_masked(TS& ts, const Ctx& c, const Ptrs& P, int64_t r0, int64_t r1, bool filter, int rfc, int lsc) {
#ifdef TEST_MAXG
    enum { MAXG = TEST_MAXG };
#else
    enum { MAXG = 12 };
#endif
    __m512i A[MAXG][5];
    uint64_t cnt[MAXG];
    uint16_t lk[MAXG];
    __m128i lkv[MAXG];
    int G = 0;
    const __m512i c100 = _mm512_set1_epi64(100);
    const __m128i constkey = _mm_set1_epi16((short)((rfc < 0 ? 0 : rfc) | ((lsc < 0 ? 0 : lsc) << 8)));
    const __m128i cut16 = _mm_set1_epi16((short)c.cutoff);       // only used when SDW == 2 (cutoff clamped to int16)
    const __m256i cut32 = _mm256_set1_epi32((int)c.cutoff);      // only used when SDW == 4 (cutoff clamped to int32)
    auto flush = [&]() {
        for (int g = 0; g < G; g++) {
            GAcc& a = ts.get(lk[g]);
            a.sq += hsum(A[g][0]); a.sep += hsum(A[g][1]); a.sdp += hsum(A[g][2]); a.sch += hsum(A[g][3]); a.sd += hsum(A[g][4]);
            a.cnt += (int64_t)cnt[g];
        }
        G = 0;
    };
    for (int64_t i = r0; i < r1; i += 8) {
        const int64_t left = r1 - i;
        const __mmask8 kt = left >= 8 ? (__mmask8)0xff : (__mmask8)((1u << left) - 1);
        __mmask8 ka = kt;
        if (filter) {
            if (SDW == 2) ka = _mm_mask_cmple_epi16_mask(kt, _mm_maskz_loadu_epi16(kt, P.sd16 + i), cut16);
            else ka = _mm256_mask_cmple_epi32_mask(kt, _mm256_maskz_loadu_epi32(kt, P.sd32 + i), cut32);
            if (!ka) continue;
        }
        __m128i key = constkey;
        if (rfc < 0) key = _mm_or_si128(key, _mm_cvtepu8_epi16(_mm_maskz_loadu_epi8((__mmask16)kt, P.rf + i)));
        if (lsc < 0) key = _mm_or_si128(key, _mm_slli_epi16(_mm_cvtepu8_epi16(_mm_maskz_loadu_epi8((__mmask16)kt, P.ls + i)), 8));
        const __m512i ve = _mm512_cvtepu32_epi64(_mm256_maskz_loadu_epi32(kt, P.e + i));
        const __m512i vd = _mm512_cvtepu8_epi64(_mm_maskz_loadu_epi8((__mmask16)kt, P.d + i));
        const __m512i vt = _mm512_cvtepu8_epi64(_mm_maskz_loadu_epi8((__mmask16)kt, P.t + i));
        const __m512i vq = _mm512_cvtepu16_epi64(_mm_maskz_loadu_epi16(kt, P.q + i));
        const __m512i dp = _mm512_mul_epu32(ve, _mm512_sub_epi64(c100, vd));
        const __m512i ch = _mm512_mul_epu32(dp, _mm512_add_epi64(c100, vt));
        __mmask8 rem = ka;
        for (int g = 0; g < G; g++) {
            const __mmask8 k = _mm_mask_cmpeq_epi16_mask(rem, key, lkv[g]);
            if (k) {
                A[g][0] = _mm512_mask_add_epi64(A[g][0], k, A[g][0], vq);
                A[g][1] = _mm512_mask_add_epi64(A[g][1], k, A[g][1], ve);
                A[g][2] = _mm512_mask_add_epi64(A[g][2], k, A[g][2], dp);
                A[g][3] = _mm512_mask_add_epi64(A[g][3], k, A[g][3], ch);
                A[g][4] = _mm512_mask_add_epi64(A[g][4], k, A[g][4], vd);
                cnt[g] += (unsigned)__builtin_popcount((unsigned)k);
                rem = (__mmask8)(rem & ~k);
                if (!rem) break;
            }
        }
        while (rem) {   // rows of groups not yet seen in this range
            if (G == MAXG) {   // too many groups for the vector kernel: finish this range row by row
                PL_GENERAL("plan.groups_scalar_fallback");
                for (unsigned m = rem; m; m &= m - 1) scalar_row(ts, c, i + __builtin_ctz(m));
                flush();
                if (i + 8 < r1) scalar_range(ts, c, i + 8, r1, filter);
                return;
            }
            alignas(16) uint16_t tmp[8];
            _mm_store_si128((__m128i*)tmp, key);
            const uint16_t kk = tmp[__builtin_ctz((unsigned)rem)];
            const int g = G++;
            lk[g] = kk; lkv[g] = _mm_set1_epi16((short)kk);
            const __mmask8 k = _mm_mask_cmpeq_epi16_mask(rem, key, lkv[g]);
            A[g][0] = _mm512_maskz_mov_epi64(k, vq);
            A[g][1] = _mm512_maskz_mov_epi64(k, ve);
            A[g][2] = _mm512_maskz_mov_epi64(k, dp);
            A[g][3] = _mm512_maskz_mov_epi64(k, ch);
            A[g][4] = _mm512_maskz_mov_epi64(k, vd);
            cnt[g] = (unsigned)__builtin_popcount((unsigned)k);
            rem = (__mmask8)(rem & ~k);
        }
    }
    flush();
}

// Register-only vector kernel for ranges with at most NG groups (NG = 2: the common mixed case; NG = 4: blocks
// around the returnflag/linestatus transition). The groups are discovered on the fly; group 0 is obtained as
// total - (groups 1..NG-1), so only NG-1 masked accumulations are needed per chunk. Handles whole 8-row chunks of
// [r0, r1) and returns the first row it did not process (an (NG+1)-th group appeared, or fewer than 8 rows are
// left); the caller hands the rest to the next kernel. At most CH rows per call.
template <int SDW, bool FILTER, int NG>
static int64_t kernel_n(TS& ts, const Ctx& c, const Ptrs& P, int64_t r0, int64_t r1, int rfc, int lsc) {
    const __m512i c100 = _mm512_set1_epi64(100), one = _mm512_set1_epi64(1);
    const __m256i constkey = _mm256_set1_epi32((rfc < 0 ? 0 : rfc) | ((lsc < 0 ? 0 : lsc) << 8));
    const __m128i cut16 = _mm_set1_epi16((short)c.cutoff);
    const __m256i cut32 = _mm256_set1_epi32((int)c.cutoff);
    const int64_t rend = r0 + ((r1 - r0) & ~(int64_t)7);
    // keys live in 32-bit lanes (values 0..65535); -1 = "group not discovered yet", never matches
    alignas(32) uint32_t kv[NG];
    __m256i K[NG];
    for (int g = 0; g < NG; g++) { kv[g] = 0xffffffffu; K[g] = _mm256_set1_epi32(-1); }
    int ng = 0;
    __m512i T0 = _mm512_setzero_si512(), T1 = T0, T2 = T0, T3 = T0, T4 = T0;
    __m512i B0[NG - 1], B1[NG - 1], B2[NG - 1], B3[NG - 1], B4[NG - 1], BC[NG - 1];
    for (int g = 0; g < NG - 1; g++) { B0[g] = T0; B1[g] = T0; B2[g] = T0; B3[g] = T0; B4[g] = T0; BC[g] = T0; }
    uint64_t cntT = 0;
    int64_t i = r0;
    while (i < rend) {
        __mmask8 ka = (__mmask8)0xff;
        if (FILTER) {
            if (SDW == 2) ka = _mm_cmple_epi16_mask(_mm_loadu_si128((const __m128i*)(P.sd16 + i)), cut16);
            else ka = _mm256_cmple_epi32_mask(_mm256_loadu_si256((const __m256i*)(P.sd32 + i)), cut32);
            if (!ka) { i += 8; continue; }
        }
        __m256i key = constkey;
        if (rfc < 0) key = _mm256_or_si256(key, _mm256_cvtepu8_epi32(_mm_loadl_epi64((const __m128i*)(P.rf + i))));
        if (lsc < 0) key = _mm256_or_si256(key, _mm256_slli_epi32(_mm256_cvtepu8_epi32(_mm_loadl_epi64((const __m128i*)(P.ls + i))), 8));
        __mmask8 m[NG];
        __mmask8 all = 0;
        for (int g = 0; g < NG; g++) { m[g] = _mm256_mask_cmpeq_epi32_mask(ka, key, K[g]); all = (__mmask8)(all | m[g]); }
        if (__builtin_expect(all != ka, 0)) {
            if (ng == NG) break;                              // one group too many for this kernel
            alignas(32) uint32_t tmp[8];
            _mm256_store_si256((__m256i*)tmp, key);
            kv[ng] = tmp[__builtin_ctz((unsigned)(ka & ~all))];
            K[ng] = _mm256_set1_epi32((int)kv[ng]);
            ng++;
            continue;                                         // redo this chunk with the new group
        }
        const __m512i ve = _mm512_cvtepu32_epi64(_mm256_loadu_si256((const __m256i*)(P.e + i)));
        const __m512i vd = _mm512_cvtepu8_epi64(_mm_loadl_epi64((const __m128i*)(P.d + i)));
        const __m512i vt = _mm512_cvtepu8_epi64(_mm_loadl_epi64((const __m128i*)(P.t + i)));
        const __m512i vq = _mm512_cvtepu16_epi64(_mm_loadu_si128((const __m128i*)(P.q + i)));
        const __m512i dp = _mm512_mul_epu32(ve, _mm512_sub_epi64(c100, vd));
        const __m512i ch = _mm512_mul_epu32(dp, _mm512_add_epi64(c100, vt));
        if (FILTER) {
            T0 = _mm512_mask_add_epi64(T0, ka, T0, vq); T1 = _mm512_mask_add_epi64(T1, ka, T1, ve);
            T2 = _mm512_mask_add_epi64(T2, ka, T2, dp); T3 = _mm512_mask_add_epi64(T3, ka, T3, ch);
            T4 = _mm512_mask_add_epi64(T4, ka, T4, vd);
            cntT += (unsigned)__builtin_popcount((unsigned)ka);
        } else {
            T0 = _mm512_add_epi64(T0, vq); T1 = _mm512_add_epi64(T1, ve); T2 = _mm512_add_epi64(T2, dp);
            T3 = _mm512_add_epi64(T3, ch); T4 = _mm512_add_epi64(T4, vd);
            cntT += 8;
        }
        for (int g = 0; g < NG - 1; g++) {
            const __mmask8 k = m[g + 1];
            B0[g] = _mm512_mask_add_epi64(B0[g], k, B0[g], vq); B1[g] = _mm512_mask_add_epi64(B1[g], k, B1[g], ve);
            B2[g] = _mm512_mask_add_epi64(B2[g], k, B2[g], dp); B3[g] = _mm512_mask_add_epi64(B3[g], k, B3[g], ch);
            B4[g] = _mm512_mask_add_epi64(B4[g], k, B4[g], vd); BC[g] = _mm512_mask_add_epi64(BC[g], k, BC[g], one);
        }
        i += 8;
    }
    if (cntT) {
        // group 0 = total - other groups (all sums are sums of non-negative values, so the differences are >= 0)
        uint64_t t[5] = {hsum(T0), hsum(T1), hsum(T2), hsum(T3), hsum(T4)};
        uint64_t cnt0 = cntT;
        for (int g = 0; g < NG - 1; g++) {
            const uint64_t b[5] = {hsum(B0[g]), hsum(B1[g]), hsum(B2[g]), hsum(B3[g]), hsum(B4[g])};
            const uint64_t cg = hsum(BC[g]);
            if (!cg) continue;
            for (int j = 0; j < 5; j++) t[j] -= b[j];
            cnt0 -= cg;
            GAcc& a = ts.get((uint16_t)kv[g + 1]);
            a.sq += b[0]; a.sep += b[1]; a.sdp += b[2]; a.sch += b[3]; a.sd += b[4]; a.cnt += (int64_t)cg;
        }
        if (cnt0) {
            GAcc& a = ts.get((uint16_t)kv[0]);
            a.sq += t[0]; a.sep += t[1]; a.sdp += t[2]; a.sch += t[3]; a.sd += t[4]; a.cnt += (int64_t)cnt0;
        }
    }
    return i;
}

template <int SDW, bool FILTER>
static inline void run_mixed(TS& ts, const Ctx& c, const Ptrs& P, int64_t s, int64_t e, int rfc, int lsc) {
#ifndef TEST_NO_KN
    if (e - s >= 8) s = kernel_n<SDW, FILTER, 2>(ts, c, P, s, e, rfc, lsc);
    if (e - s >= 8) s = kernel_n<SDW, FILTER, 4>(ts, c, P, s, e, rfc, lsc);
#endif
    if (s < e) kernel_masked<SDW>(ts, c, P, s, e, FILTER, rfc, lsc);   // tail rows, or more than 4 groups
}

#endif   // HAVE_FAST

static void process_item(TS& ts, const Ctx& c, uint64_t item) {
    const int64_t b = (int64_t)(item >> 1);
    const bool filter = (item & 1) != 0;
    const int64_t r0 = b * c.B, r1 = std::min(c.n, r0 + c.B);
#if HAVE_FAST
    if (c.fast) {
        int rfc = -1, lsc = -1;
        if (c.rf.z && c.rf.z[2 * b] == c.rf.z[2 * b + 1] && c.rf.z[2 * b] >= 0 && c.rf.z[2 * b] <= 255) rfc = (int)c.rf.z[2 * b];
        if (c.ls.z && c.ls.z[2 * b] == c.ls.z[2 * b + 1] && c.ls.z[2 * b] >= 0 && c.ls.z[2 * b] <= 255) lsc = (int)c.ls.z[2 * b];
        for (int64_t s = r0; s < r1; s += (int64_t)CH) {
            const int64_t e = std::min(r1, s + (int64_t)CH);
            const Ptrs& P = c.gp;
            int64_t s2 = s;
#ifndef TEST_NO_PLAIN
            if (!filter && rfc >= 0 && lsc >= 0)
#else
            if (false)
#endif
            {
                const int64_t n8 = (e - s) & ~(int64_t)7;
                if (n8) {
                    uint64_t out[5];
                    kernel_plain(P.q + s, P.e + s, P.d + s, P.t + s, n8, out);
                    GAcc& a = ts.get((uint16_t)(rfc | (lsc << 8)));
                    a.sq += out[0]; a.sep += out[1]; a.sdp += out[2]; a.sch += out[3]; a.sd += out[4]; a.cnt += n8;
                }
                s2 = s + n8;
                if (s2 == e) continue;
            }
            if (c.sd.width == 2) { if (filter) run_mixed<2, true>(ts, c, P, s2, e, rfc, lsc); else run_mixed<2, false>(ts, c, P, s2, e, rfc, lsc); }
            else { if (filter) run_mixed<4, true>(ts, c, P, s2, e, rfc, lsc); else run_mixed<4, false>(ts, c, P, s2, e, rfc, lsc); }
        }
        return;
    }
#endif
    scalar_range(ts, c, r0, r1, filter);
}

static void* thread_main(void* arg);

// Thread `ts.idx` creates the threads idx+1 .. end-1 as a binomial tree (the number of running threads doubles per
// creation round instead of growing by one). Worker stacks come from one arena mapped by main. Threads are never
// joined: main waits for the work items, not for the threads (see main).
static void spawn_tree(TS& ts) {
    Ctx& c = *ts.ctx;
    const int64_t nw = (int64_t)c.work.size();
    int a = ts.idx, b = ts.end;
    while (b - a > 1) {
        if (c.next.load(std::memory_order_relaxed) >= nw) break;   // everything is already claimed: no more threads
        const int mid = a + (b - a + 1) / 2;
        TS& child = *c.ts[mid];
        child.idx = mid; child.end = b;
        pthread_attr_t at;
        pthread_attr_init(&at);
        pthread_attr_setstack(&at, c.arena + (size_t)(mid - 1) * STACK_BYTES, STACK_BYTES);
        (void)pthread_create(&c.th[mid], &at, thread_main, &child);   // on failure: fewer threads, still correct
        pthread_attr_destroy(&at);
        b = mid;
    }
}
static void run_work(TS& ts) {
    Ctx& c = *ts.ctx;
    const int64_t nw = (int64_t)c.work.size();
    for (;;) {
        const int64_t w0 = c.next.fetch_add(CLAIM, std::memory_order_relaxed);
        if (w0 >= nw) break;
        const int64_t w1 = std::min<int64_t>(nw, w0 + CLAIM);
        for (int64_t w = w0; w < w1; w++) process_item(ts, c, c.work[(size_t)w]);
#ifdef TIMING
        ts.items += (int)(w1 - w0);
#endif
        // publishes this thread's accumulators for these items; the last item wakes main if it sleeps
        if (c.completed.fetch_add(w1 - w0, std::memory_order_acq_rel) + (w1 - w0) == nw) {
            pthread_mutex_lock(&c.mu);
            pthread_cond_broadcast(&c.cv);
            pthread_mutex_unlock(&c.mu);
        }
    }
}
static void* thread_main(void* arg) {
    TS& ts = *(TS*)arg;
#ifdef TIMING
    ts.t_start = now_ms() - g_t0;
#endif
    spawn_tree(ts);
#ifdef TIMING
    ts.t_work = now_ms() - g_t0;
#endif
    run_work(ts);
#ifdef TIMING
    ts.t_end = now_ms() - g_t0;
#endif
    return nullptr;
}

// ---------------------------------------------------------------------------------------------------------------
// Output
// ---------------------------------------------------------------------------------------------------------------
static void put_dec(std::string& o, i128 v, int scale) {
    const bool neg = v < 0;
    u128 u = neg ? (u128)0 - (u128)v : (u128)v;
    char buf[64]; int n = 0;
    while (u) { buf[n++] = (char)('0' + (int)(u % 10)); u /= 10; }
    while (n < scale + 1) buf[n++] = '0';
    if (neg) o.push_back('-');
    for (int i = n - 1; i >= 0; i--) { o.push_back(buf[i]); if (i == scale && scale > 0) o.push_back('.'); }
}
static void put_double(std::string& o, double x) {
    char buf[64];
    for (int prec = 15; prec <= 17; prec++) {
        snprintf(buf, sizeof buf, "%.*g", prec, x);
        if (prec == 17 || strtod(buf, nullptr) == x) break;
    }
    o += buf;
}
static double avg_of(i128 sum, int64_t cnt) {   // sum is in hundredths
    return (double)((long double)sum / (long double)cnt / 100.0L);
}
static bool fits38(i128 v) {   // |v| < 10^38 (DECIMAL(38,x) range)
    static const u128 lim = (u128)10000000000000000000ULL * (u128)10000000000000000000ULL;   // 10^38
    u128 u = v < 0 ? (u128)0 - (u128)v : (u128)v;
    return u < lim;
}

int main(int argc, char** argv) {
#ifdef TIMING
    g_t0 = now_ms();
#endif
    if (argc != 4) fatal("usage: q01 <store_dir> <num_threads> <cutoff YYYY-MM-DD>");
    int T = atoi(argv[2]);
    if (T < 1) T = 1;
    int64_t cutoff;
    if (!parse_date(argv[3], &cutoff)) fatal("invalid date parameter: ", argv[3]);

    static Ctx c;
    load_catalog(argv[1], c);
    PL_FAST("enc.flags_char1");
    TMARK("catalog");
    if (c.n == 0) _exit(0);

    // l_shipdate <= cutoff, with the cutoff clamped to the stored integer type (exact for every stored value).
    {
        const int w = c.sd.width;
        const int64_t tmin = w == 8 ? INT64_MIN : -((int64_t)1 << (8 * w - 1));
        const int64_t tmax = w == 8 ? INT64_MAX : ((int64_t)1 << (8 * w - 1)) - 1;
        if (cutoff < tmin) { PL_FAST("plan.empty_result_shortcut"); _exit(0); }                       // no stored value can qualify -> empty result
        if (cutoff > tmax) cutoff = tmax;
        PL_DECIDE("minmax.l_shipdate", c.sd.has_min && c.sd.has_max);
        if (c.sd.has_min && cutoff < c.sd.min) { PL_FAST("plan.empty_result_shortcut"); _exit(0); }   // fact: column minimum -> empty result
    }
    c.cutoff = cutoff;
#ifdef TEST_NOZONE   // dev only: behave as if the store had no zone maps / no min-max facts for the three key columns
    c.sd.z = c.rf.z = c.ls.z = nullptr; c.sd.has_min = c.sd.has_max = false;
#endif
#ifdef TEST_SD32     // dev only: exercise the int32 l_shipdate kernels on a widened private copy
    {
        int32_t* w32 = new int32_t[(size_t)c.n];
        for (int64_t i = 0; i < c.n; i++) w32[i] = (int32_t)c.sd.get(i);
        c.sd.v = (const uint8_t*)w32; c.sd.width = 4;
    }
#endif

#if HAVE_FAST
    c.fast = c.qty.width == 2 && c.qty.has_min && c.qty.min >= 0
          && c.ep.width == 4 && c.ep.has_min && c.ep.has_max && c.ep.min >= 0 && c.ep.max <= 42949672
          && c.disc.width == 1 && c.disc.has_min && c.disc.has_max && c.disc.min >= 0 && c.disc.max <= 100
          && c.tax.width == 1 && c.tax.has_min && c.tax.min >= 0
          && (c.sd.width == 2 || c.sd.width == 4);
#endif
{ const bool pl_w = HAVE_FAST && c.qty.width == 2 && c.ep.width == 4 && c.disc.width == 1 && c.tax.width == 1 && (c.sd.width == 2 || c.sd.width == 4);
      PL_DECIDE("col_widths", pl_w);
      if (pl_w) PL_DECIDE("minmax.arith_bound", c.fast); }
    c.gp.q = (const int16_t*)c.qty.v; c.gp.e = (const int32_t*)c.ep.v; c.gp.d = (const int8_t*)c.disc.v; c.gp.t = (const int8_t*)c.tax.v;
    c.gp.rf = c.rf.v; c.gp.ls = c.ls.v; c.gp.sd16 = (const int16_t*)c.sd.v; c.gp.sd32 = (const int32_t*)c.sd.v;

    // Work list from the l_shipdate zone map.
    const bool all_full = c.sd.has_max && c.sd.max <= cutoff;   // fact: column maximum -> every row qualifies
    if (!all_full) PL_DECIDE("zone.l_shipdate", c.sd.z != nullptr);
    c.work.reserve((size_t)c.nblocks);
    for (int64_t b = 0; b < c.nblocks; b++) {
        bool filter = !all_full;
        if (filter && c.sd.z) {
            if (c.sd.z[2 * b] > cutoff) continue;            // no row of the block qualifies
            if (c.sd.z[2 * b + 1] <= cutoff) filter = false;  // every row of the block qualifies
        }
        c.work.push_back(((uint64_t)b << 1) | (filter ? 1u : 0u));
    }
    const int64_t nw = (int64_t)c.work.size();
    if (nw == 0) { PL_FAST("plan.empty_result_shortcut"); _exit(0); }
    if (c.fast) { PL_DECIDE("zone.l_returnflag", c.rf.z != nullptr); PL_DECIDE("zone.l_linestatus", c.ls.z != nullptr); }

    // Creating a thread costs about as much as scanning several blocks, so with per-thread cost c and work W the
    // wall time ~ c*n + W/n is minimal near n ~ sqrt(W/c): use about sqrt(#blocks) threads, at most num_threads.
    const int nthr = (int)std::max<int64_t>(1, std::min<int64_t>(T, (int64_t)(THREAD_FACTOR * std::sqrt((double)nw) + 0.5)));
    c.nthr = nthr;
    c.ts = new TS*[(size_t)nthr];
    c.th = new pthread_t[(size_t)nthr];
    for (int i = 0; i < nthr; i++) { c.ts[i] = new TS(); c.ts[i]->ctx = &c; }
    if (nthr > 1) {
        c.arena = (char*)mmap(nullptr, (size_t)(nthr - 1) * STACK_BYTES, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
        if (c.arena == (char*)MAP_FAILED) fatal("mmap of the thread stacks failed");
    }
    c.ts[0]->idx = 0; c.ts[0]->end = nthr;
    spawn_tree(*c.ts[0]);
    TMARK("spawned");
    run_work(*c.ts[0]);
    TMARK("main done");
    // Wait until every work item is processed (not for the threads: one that the OS has not scheduled yet finds no
    // work left and never touches its accumulators). completed == nw makes all accumulators final and visible.
    if (c.completed.load(std::memory_order_acquire) != nw) {
        for (int spin = 0; spin < 20000 && c.completed.load(std::memory_order_acquire) != nw; spin++) __builtin_ia32_pause();
        if (c.completed.load(std::memory_order_acquire) != nw) {
            pthread_mutex_lock(&c.mu);
            while (c.completed.load(std::memory_order_acquire) != nw) pthread_cond_wait(&c.cv, &c.mu);
            pthread_mutex_unlock(&c.mu);
        }
    }
    TMARK("all done");
#ifdef TIMING
    for (int i = 0; i < nthr; i++) fprintf(stderr, "  thr %2d start %.3f work %.3f end %.3f items %d\n", i, c.ts[i]->t_start, c.ts[i]->t_work, c.ts[i]->t_end, c.ts[i]->items);
#endif

    // Merge
    struct Row { uint16_t key; GAcc a; };
    std::vector<Row> rows;
    bool ovf = false;
    for (int i = 0; i < nthr; i++) {
        TS& t = *c.ts[i];
        ovf |= t.ovf;
        for (size_t g = 0; g < t.keys.size(); g++) {
            if (t.accs[g].cnt == 0) continue;
            rows.push_back(Row{t.keys[g], t.accs[g]});
        }
    }
    auto ord = [](uint16_t k) { return (unsigned)((k & 0xff) << 8) | (unsigned)(k >> 8); };   // returnflag, then linestatus
    std::sort(rows.begin(), rows.end(), [&](const Row& x, const Row& y) { return ord(x.key) < ord(y.key); });
    std::vector<Row> out;
    for (const Row& r : rows) {
        if (!out.empty() && out.back().key == r.key) {
            GAcc& a = out.back().a;
            a.sq += r.a.sq; a.sep += r.a.sep; a.sd += r.a.sd; a.cnt += r.a.cnt;
            if (__builtin_add_overflow(a.sdp, r.a.sdp, &a.sdp)) ovf = true;
            if (__builtin_add_overflow(a.sch, r.a.sch, &a.sch)) ovf = true;
        } else out.push_back(r);
    }
    for (const Row& r : out)
        if (!fits38(r.a.sq) || !fits38(r.a.sep) || !fits38(r.a.sdp) || !fits38(r.a.sch)) ovf = true;
    if (ovf) PL_REFUSE("overflow.int128"), violated("an aggregate exceeds the DECIMAL(38) / 128-bit range");

    std::string o;
    o.reserve(out.size() * 200 + 16);
    for (const Row& r : out) {
        const GAcc& a = r.a;
        o.push_back((char)(r.key & 0xff)); o.push_back('|');
        o.push_back((char)(r.key >> 8)); o.push_back('|');
        put_dec(o, a.sq, 2); o.push_back('|');
        put_dec(o, a.sep, 2); o.push_back('|');
        put_dec(o, a.sdp, 4); o.push_back('|');
        put_dec(o, a.sch, 6); o.push_back('|');
        put_double(o, avg_of(a.sq, a.cnt)); o.push_back('|');
        put_double(o, avg_of(a.sep, a.cnt)); o.push_back('|');
        put_double(o, avg_of(a.sd, a.cnt)); o.push_back('|');
        o += std::to_string(a.cnt);
        o.push_back('\n');
    }
    const char* p = o.data(); size_t left = o.size();
    while (left) {
        ssize_t r = ::write(1, p, left);
        if (r < 0 && errno == EINTR) continue;
        if (r <= 0) _exit(1);
        p += r; left -= (size_t)r;
    }
    TMARK("written");
    _exit(0);
}
