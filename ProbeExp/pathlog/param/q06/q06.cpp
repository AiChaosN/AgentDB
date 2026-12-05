// q06 -- parameterized TPC-H Q6 on an AgentDB store.
//   SELECT sum(l_extendedprice * l_discount) FROM lineitem
//   WHERE l_shipdate >= $1 AND l_shipdate < $2 AND l_discount BETWEEN $3 AND $4 AND l_quantity < $5
// Usage: ./q06 <store_dir> <num_threads> <date1> <date2> <disc_lo> <disc_hi> <qty_bound>
#include <immintrin.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

#include <fcntl.h>
#include <linux/futex.h>
#include <pthread.h>
#include <sys/syscall.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

typedef __int128 i128;
#include "../../pathlog.h"   // [pathlog] instrumentation: PATH lines on stderr

#ifdef Q06_PROF
#include <chrono>
static auto t_start = std::chrono::steady_clock::now();
static const char* prof_l[32]; static double prof_t[32]; static int prof_n = 0;
#define PROF(label) do { prof_l[prof_n] = label; \
    prof_t[prof_n++] = std::chrono::duration<double, std::micro>(std::chrono::steady_clock::now() - t_start).count(); } while (0)
static void prof_dump() { double p = 0; for (int i = 0; i < prof_n; i++) { std::fprintf(stderr, "%s %.1f  ", prof_l[i], prof_t[i] - p); p = prof_t[i]; } std::fprintf(stderr, "\n"); }
#else
#define PROF(label) do {} while (0)
#endif

[[noreturn]] static void die(int code, const char* fmt, const char* s) {
    std::fprintf(stderr, fmt, s);
    std::fputc('\n', stderr);
    std::fflush(stderr);
    _exit(code);
}

// ------------------------------------------------------------------------------------------------
// Parameter parsing with DuckDB cast semantics.
// ------------------------------------------------------------------------------------------------
static std::string trim(const char* s) {
    std::string r(s);
    size_t a = 0, b = r.size();
    while (a < b && std::isspace((unsigned char)r[a])) a++;
    while (b > a && std::isspace((unsigned char)r[b - 1])) b--;
    return r.substr(a, b - a);
}

static int64_t days_from_civil64(int64_t y, int64_t m, int64_t d) {
    y -= m <= 2;
    const int64_t era = (y >= 0 ? y : y - 399) / 400;
    const int64_t yoe = y - era * 400;
    const int64_t doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
    const int64_t doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    return era * 146097 + doe - 719468;
}

const int64_t POS_INF = INT64_MAX, NEG_INF = INT64_MIN;

// CAST(<string> AS DATE): YYYY-MM-DD (separators - / . or space, 1-2 digit month/day), optional time part
// after 'T' or ' ', optional " (BC)", and the special values infinity / -infinity.
static int64_t parse_date(const char* arg) {
    std::string s = trim(arg);
    std::string low;
    for (char c : s) low.push_back((char)std::tolower((unsigned char)c));
    if (low == "infinity" || low == "+infinity") return POS_INF;
    if (low == "-infinity") return NEG_INF;
    size_t i = 0;
    auto digits = [&](int64_t& v, int maxd) {
        size_t st = i; v = 0;
        while (i < s.size() && std::isdigit((unsigned char)s[i]) && (int)(i - st) < maxd) v = v * 10 + (s[i++] - '0');
        return i > st;
    };
    int64_t y, m, d;
    if (!digits(y, 9)) die(1, "Conversion Error: invalid date '%s'", arg);
    if (i >= s.size()) die(1, "Conversion Error: invalid date '%s'", arg);
    char sep = s[i];
    if (sep != '-' && sep != '/' && sep != '.' && sep != ' ') die(1, "Conversion Error: invalid date '%s'", arg);
    i++;
    if (!digits(m, 2)) die(1, "Conversion Error: invalid date '%s'", arg);
    if (i >= s.size() || s[i] != sep) die(1, "Conversion Error: invalid date '%s'", arg);
    i++;
    if (!digits(d, 2)) die(1, "Conversion Error: invalid date '%s'", arg);
    bool bc = false;
    std::string rest = low.substr(i);
    if (!rest.empty()) {
        size_t bcpos = rest.find("(bc)");
        if (bcpos != std::string::npos) { bc = true; rest = trim(rest.substr(0, bcpos).c_str()); }
        if (!rest.empty() && rest[0] != 't' && rest[0] != ' ') die(1, "Conversion Error: invalid date '%s'", arg);
    }
    if (m < 1 || m > 12) die(1, "Conversion Error: invalid date '%s'", arg);
    if (bc) y = 1 - y;   // 1 BC == year 0
    static const int mdays[] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    bool leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    int64_t md = mdays[m - 1] + (m == 2 && leap ? 1 : 0);
    if (d < 1 || d > md) die(1, "Conversion Error: invalid date '%s'", arg);
    return days_from_civil64(y, m, d);
}

// CAST(<string> AS DECIMAL(15,2)) -> exact hundredths, rounding half away from zero (DuckDB behaviour).
static int64_t parse_dec2(const char* arg) {
    std::string s = trim(arg);
    size_t i = 0;
    bool neg = false;
    if (i < s.size() && (s[i] == '+' || s[i] == '-')) { neg = s[i] == '-'; i++; }
    std::string dig;          // all mantissa digits
    int64_t point = -1;       // number of mantissa digits before '.'
    bool any = false;
    for (; i < s.size(); i++) {
        char c = s[i];
        if (std::isdigit((unsigned char)c)) { dig.push_back(c); any = true; }
        else if (c == '.' && point < 0) point = (int64_t)dig.size();
        else break;
    }
    if (!any) die(1, "Conversion Error: invalid decimal '%s'", arg);
    if (point < 0) point = (int64_t)dig.size();
    int64_t ex = 0;
    if (i < s.size() && (s[i] == 'e' || s[i] == 'E')) {
        i++;
        bool eneg = false;
        if (i < s.size() && (s[i] == '+' || s[i] == '-')) { eneg = s[i] == '-'; i++; }
        size_t st = i;
        while (i < s.size() && std::isdigit((unsigned char)s[i])) { if (ex < 100000) ex = ex * 10 + (s[i] - '0'); i++; }
        if (i == st) die(1, "Conversion Error: invalid decimal '%s'", arg);
        if (eneg) ex = -ex;
    }
    if (i != s.size()) die(1, "Conversion Error: invalid decimal '%s'", arg);
    // value = 0.<dig> * 10^(point+ex); hundredths = digits up to position point+ex+2, round on the next digit.
    int64_t keep = point + ex + 2;   // number of leading mantissa digits that form the integer of hundredths
    i128 v = 0;
    for (int64_t k = 0; k < keep; k++) {
        int dgt = k < (int64_t)dig.size() ? dig[k] - '0' : 0;
        v = v * 10 + dgt;
        if (v > (i128)1000000000000000LL * 10) die(1, "Conversion Error: decimal out of range '%s'", arg);
    }
    if (keep >= 0 && keep < (int64_t)dig.size() && dig[keep] >= '5') v += 1;
    if (v >= (i128)1000000000000000LL) die(1, "Conversion Error: decimal out of range for DECIMAL(15,2) '%s'", arg);
    return neg ? -(int64_t)v : (int64_t)v;
}

// ------------------------------------------------------------------------------------------------
// Minimal store reader (same format and rules as published store.h / CATALOG.md §2, §7, but it parses only
// the catalog lines of the 4 lineitem columns this query reads and maps only their files: the full
// store.h constructor costs ~0.6 ms here (150 mmaps + parsing every line), this one ~30 us).
// ------------------------------------------------------------------------------------------------
struct Col {
    const char* name;
    bool found = false;
    bool is_int = false;     // enc=int
    int width = 0;
    int64_t n = -1, min = 0, max = 0;
    bool has_zone = false;
    bool has_min = false, has_max = false;
    const void* v = nullptr;          // values
    const int64_t* z = nullptr;       // zone map (min,max) per block, mapped on demand
    int64_t nblocks = 0;
    int64_t zone_min(int64_t b) const { return z[2 * b]; }
    int64_t zone_max(int64_t b) const { return z[2 * b + 1]; }
};

static const void* map_file(const std::string& path, size_t expect) {
    int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) die(1, "adb: cannot open %s", path.c_str());
    struct stat st;
    if (fstat(fd, &st) != 0 || (size_t)st.st_size != expect) die(1, "adb: unexpected size of %s", path.c_str());
    if (expect == 0) { ::close(fd); static const uint64_t zero[2] = {0, 0}; return zero; }
    void* p = mmap(nullptr, expect, PROT_READ, MAP_SHARED, fd, 0);
    ::close(fd);
    if (p == MAP_FAILED) die(1, "adb: mmap %s failed", path.c_str());
    return p;
}

struct Lineitem {
    std::string dir;
    int64_t rows = -1, block = 0;
    Col cols[4];   // shipdate, discount, quantity, extendedprice

    void open(const std::string& d) {
        dir = d;
        const char* names[4] = {"l_shipdate", "l_discount", "l_quantity", "l_extendedprice"};
        for (int i = 0; i < 4; i++) cols[i].name = names[i];
        std::string path = d + "/catalog.txt";
        int fd = ::open(path.c_str(), O_RDONLY);
        if (fd < 0) die(1, "adb: cannot open %s", path.c_str());
        std::string all;
        char buf[65536];
        ssize_t got;
        while ((got = ::read(fd, buf, sizeof buf)) > 0) all.append(buf, (size_t)got);
        ::close(fd);
        bool fmt_ok = false;
        int64_t store_block = 0;
        const char* p = all.data();
        const char* end = p + all.size();
        while (p < end) {
            const char* e = (const char*)memchr(p, '\n', (size_t)(end - p));
            if (!e) e = end;
            std::string_view line(p, (size_t)(e - p));
            p = e + 1;
            // only "store ...", "table lineitem ..." and "col lineitem ..." lines matter here
            auto starts = [&](const char* pre) { size_t l = strlen(pre); return line.size() >= l && memcmp(line.data(), pre, l) == 0; };
            if (!starts("store") && !starts("table") && !starts("col")) continue;
            if (!starts("store") && line.find(" lineitem ") == std::string_view::npos) continue;
            // tokens
            std::string_view tok[64];
            int nt = 0;
            size_t i = 0;
            while (i < line.size() && nt < 64) {
                while (i < line.size() && (line[i] == ' ' || line[i] == '\t')) i++;
                size_t j = i;
                while (j < line.size() && line[j] != ' ' && line[j] != '\t') j++;
                if (j > i) tok[nt++] = line.substr(i, j - i);
                i = j;
            }
            if (nt == 0 || tok[0][0] == '#') continue;
            auto kv = [&](int from, std::string_view key, std::string_view& out) {
                for (int k = from; k < nt; k++) {
                    size_t eq = tok[k].find('=');
                    if (eq != std::string_view::npos && tok[k].substr(0, eq) == key) { out = tok[k].substr(eq + 1); return true; }
                }
                return false;
            };
            auto num = [](std::string_view v) { return std::strtoll(std::string(v).c_str(), nullptr, 10); };
            std::string_view v;
            if (tok[0] == "store") {
                if (kv(1, "format", v) && v == "adb1") fmt_ok = true;
                if (kv(1, "block_rows", v)) store_block = num(v);
            } else if (tok[0] == "table" && nt >= 2 && tok[1] == "lineitem") {
                if (kv(2, "rows", v)) rows = num(v);
                if (kv(2, "block", v)) block = num(v);
            } else if (tok[0] == "col" && nt >= 3 && tok[1] == "lineitem") {
                for (Col& c : cols) {
                    if (tok[2] != c.name) continue;
                    c.found = true;
                    c.is_int = kv(3, "enc", v) && v == "int";
                    c.width = kv(3, "width", v) ? (int)num(v) : 0;
                    c.n = kv(3, "n", v) ? num(v) : rows;
                    c.has_min = kv(3, "min", v); c.min = c.has_min ? num(v) : 0;
                    c.has_max = kv(3, "max", v); c.max = c.has_max ? num(v) : 0;
                    c.has_zone = kv(3, "zone", v) && v == "1";
                }
            }
        }
        PROF("parse");
        if (!fmt_ok) PL_REFUSE("format.store_adb1"), die(3, "ASSUMPTION VIOLATED: %s", "store format is not adb1");
        if (block <= 0) block = store_block;
        if (rows < 0 || block <= 0) PL_REFUSE("format.table_line"), die(3, "ASSUMPTION VIOLATED: %s", "lineitem table line missing");
        for (Col& c : cols) {
            if (!c.found) PL_REFUSE("format.column_missing"), die(3, "ASSUMPTION VIOLATED: lineitem.%s missing from catalog", c.name);
            if (!c.is_int || !(c.width == 1 || c.width == 2 || c.width == 4 || c.width == 8))
                PL_REFUSE("format.numeric_enc_int"), die(3, "ASSUMPTION VIOLATED: lineitem.%s is not an Int-encoded column", c.name);
            if (c.n != rows) PL_REFUSE("format.column_rows"), die(3, "ASSUMPTION VIOLATED: lineitem.%s has n != rows", c.name);
            // min/max (facts) are used to clamp the bounds; if a store lacks them, the type range is a valid bound
            const int64_t tmin = c.width == 8 ? INT64_MIN : -((int64_t)1 << (8 * c.width - 1));
            if (!c.has_min) c.min = tmin;
            if (!c.has_max) c.max = c.width == 8 ? INT64_MAX : ((int64_t)1 << (8 * c.width - 1)) - 1;
            if (c.min > c.max) PL_REFUSE("format.minmax_order"), die(3, "ASSUMPTION VIOLATED: lineitem.%s has min > max", c.name);
            c.v = map_file(dir + "/lineitem/" + c.name + ".v", (size_t)c.n * (size_t)c.width);
            c.nblocks = c.n == 0 ? 0 : (c.n + block - 1) / block;
        }
    }
    // zone maps are mapped only for the columns whose predicate can exclude blocks
    bool map_zone(Col& c) {
        if (!c.has_zone) return false;
        c.z = (const int64_t*)map_file(dir + "/lineitem/" + c.name + ".z", (size_t)c.nblocks * 16);
        return true;
    }
};

// Widen n values starting at row b into int64.
static void load_i64(const Col& c, int64_t b, int64_t n, int64_t* out) {
    switch (c.width) {
        case 1: { auto s = (const int8_t*)c.v + b; for (int64_t i = 0; i < n; i++) out[i] = s[i]; break; }
        case 2: { auto s = (const int16_t*)c.v + b; for (int64_t i = 0; i < n; i++) out[i] = s[i]; break; }
        case 4: { auto s = (const int32_t*)c.v + b; for (int64_t i = 0; i < n; i++) out[i] = s[i]; break; }
        default: { auto s = (const int64_t*)c.v + b; for (int64_t i = 0; i < n; i++) out[i] = s[i]; break; }
    }
}

// ------------------------------------------------------------------------------------------------
// Query kernels
// ------------------------------------------------------------------------------------------------
struct Bounds {
    int64_t dlo, dhi;     // l_shipdate in [dlo, dhi]  (inclusive, clamped to the column's [min,max])
    int64_t clo, chi;     // l_discount in [clo, chi]
    int64_t qhi;          // l_quantity <= qhi
};

// Fast kernel over rows [0,n) of one block: shipdate int16, discount int8, quantity int16, extendedprice int32.
// MUL32: every product ep*disc of a qualifying row fits in int32 (checked from the column min/max).
template <bool CHECK_DATE, bool MUL32>
static inline void kernel_fast(const int16_t* __restrict sd, const int8_t* __restrict dc, const int16_t* __restrict qt,
                               const int32_t* __restrict ep, int64_t n, const Bounds& B, __m512i& acc, int64_t& cnt) {
    const __m512i vdlo = _mm512_set1_epi16((int16_t)B.dlo), vdhi = _mm512_set1_epi16((int16_t)B.dhi);
    const __m256i vclo = _mm256_set1_epi8((int8_t)B.clo), vchi = _mm256_set1_epi8((int8_t)B.chi);
    const __m512i vqhi = _mm512_set1_epi16((int16_t)B.qhi);
    __m512i a0 = _mm512_setzero_si512(), a1 = _mm512_setzero_si512();
    int64_t c = 0;
    int64_t i = 0;
    for (; i + 32 <= n; i += 32) {
        __m256i d = _mm256_loadu_si256((const __m256i*)(dc + i));
        __mmask32 m = _mm256_cmpge_epi8_mask(d, vclo);
        m = _mm256_mask_cmple_epi8_mask(m, d, vchi);
        __m512i q = _mm512_loadu_si512((const void*)(qt + i));
        m = _mm512_mask_cmple_epi16_mask(m, q, vqhi);
        if (CHECK_DATE) {
            __m512i s = _mm512_loadu_si512((const void*)(sd + i));
            m = _mm512_mask_cmpge_epi16_mask(m, s, vdlo);
            m = _mm512_mask_cmple_epi16_mask(m, s, vdhi);
        }
        if (!m) continue;
        c += __builtin_popcount((uint32_t)m);
        __m512i e0 = _mm512_loadu_si512((const void*)(ep + i));
        __m512i e1 = _mm512_loadu_si512((const void*)(ep + i + 16));
        __m512i d0 = _mm512_cvtepi8_epi32(_mm256_castsi256_si128(d));
        __m512i d1 = _mm512_cvtepi8_epi32(_mm256_extracti128_si256(d, 1));
        if (MUL32) {
            __m512i p0 = _mm512_maskz_mullo_epi32((__mmask16)m, e0, d0);
            __m512i p1 = _mm512_maskz_mullo_epi32((__mmask16)(m >> 16), e1, d1);
            a0 = _mm512_add_epi64(a0, _mm512_cvtepi32_epi64(_mm512_castsi512_si256(p0)));
            a1 = _mm512_add_epi64(a1, _mm512_cvtepi32_epi64(_mm512_extracti64x4_epi64(p0, 1)));
            a0 = _mm512_add_epi64(a0, _mm512_cvtepi32_epi64(_mm512_castsi512_si256(p1)));
            a1 = _mm512_add_epi64(a1, _mm512_cvtepi32_epi64(_mm512_extracti64x4_epi64(p1, 1)));
        } else {   // 32x32->64 signed multiplies (_mm512_mul_epi32 uses the low 32 bits of each 64-bit lane)
            d0 = _mm512_maskz_mov_epi32((__mmask16)m, d0);
            d1 = _mm512_maskz_mov_epi32((__mmask16)(m >> 16), d1);
            a0 = _mm512_add_epi64(a0, _mm512_mul_epi32(_mm512_cvtepi32_epi64(_mm512_castsi512_si256(e0)),
                                                       _mm512_cvtepi32_epi64(_mm512_castsi512_si256(d0))));
            a1 = _mm512_add_epi64(a1, _mm512_mul_epi32(_mm512_cvtepi32_epi64(_mm512_extracti64x4_epi64(e0, 1)),
                                                       _mm512_cvtepi32_epi64(_mm512_extracti64x4_epi64(d0, 1))));
            a0 = _mm512_add_epi64(a0, _mm512_mul_epi32(_mm512_cvtepi32_epi64(_mm512_castsi512_si256(e1)),
                                                       _mm512_cvtepi32_epi64(_mm512_castsi512_si256(d1))));
            a1 = _mm512_add_epi64(a1, _mm512_mul_epi32(_mm512_cvtepi32_epi64(_mm512_extracti64x4_epi64(e1, 1)),
                                                       _mm512_cvtepi32_epi64(_mm512_extracti64x4_epi64(d1, 1))));
        }
    }
    int64_t tail = 0;
    for (; i < n; i++) {
        int64_t s = sd[i], d = dc[i], q = qt[i];
        bool ok = d >= B.clo && d <= B.chi && q <= B.qhi && (!CHECK_DATE || (s >= B.dlo && s <= B.dhi));
        if (ok) { tail += (int64_t)ep[i] * d; c++; }
    }
    acc = _mm512_add_epi64(acc, _mm512_add_epi64(a0, a1));
    acc = _mm512_add_epi64(acc, _mm512_set_epi64(0, 0, 0, 0, 0, 0, 0, tail));
    cnt += c;
}

// Generic kernel: any integer widths, values widened to int64; exact __int128 accumulation.
static void kernel_generic(const Col& SD, const Col& DC, const Col& QT, const Col& EP, int64_t b, int64_t e,
                           const Bounds& B, i128& sum, int64_t& cnt) {
    const int64_t CH = 512;
    int64_t s[CH], d[CH], q[CH], x[CH];
    for (int64_t c0 = b; c0 < e; c0 += CH) {
        int64_t n = std::min(CH, e - c0);
        load_i64(SD, c0, n, s); load_i64(DC, c0, n, d); load_i64(QT, c0, n, q); load_i64(EP, c0, n, x);
        for (int64_t i = 0; i < n; i++) {
            if (s[i] >= B.dlo && s[i] <= B.dhi && d[i] >= B.clo && d[i] <= B.chi && q[i] <= B.qhi) {
                sum += (i128)x[i] * d[i];
                cnt++;
            }
        }
    }
}

static void print_result(i128 sum, int64_t cnt) {
    char buf[64];
    if (cnt == 0) { std::fputs("NULL\n", stdout); return; }   // SUM over no rows is NULL
    bool neg = sum < 0;
    unsigned __int128 u = neg ? (unsigned __int128)(-sum) : (unsigned __int128)sum;
    unsigned frac = (unsigned)(u % 10000);                     // DECIMAL(38,4): 4 fractional digits
    unsigned __int128 ip = u / 10000;
    char tmp[48];
    int n = 0;
    do { tmp[n++] = char('0' + (int)(ip % 10)); ip /= 10; } while (ip);
    int k = 0;
    if (neg) buf[k++] = '-';
    while (n) buf[k++] = tmp[--n];
    buf[k++] = '.';
    buf[k++] = char('0' + frac / 1000); buf[k++] = char('0' + frac / 100 % 10);
    buf[k++] = char('0' + frac / 10 % 10); buf[k++] = char('0' + frac % 10);
    buf[k++] = '\n';
    fwrite(buf, 1, (size_t)k, stdout);
}

[[noreturn]] static void finish(i128 sum, int64_t cnt) {
    print_result(sum, cnt);
    std::fflush(stdout);
#ifdef Q06_PROF
    prof_dump();
#endif
    _exit(0);   // skip destructors / munmaps: the kernel tears the address space down anyway
}

// ------------------------------------------------------------------------------------------------
// Parallel driver
// ------------------------------------------------------------------------------------------------
struct alignas(64) Range {            // candidate-list range [lo,hi) of one thread, packed lo<<32|hi
    std::atomic<uint64_t> lohi;
};
// Completion: a thread registers in g_active before taking any block and adds its partial result under
// g_lock before deregistering. Ranges only shrink, so once the main thread has found every range empty no
// thread can take a block any more, and g_active == 0 then means every taken block is in g_sum/g_cnt.
// Threads that start after the work is gone (thread creation is slow) are never waited for.
static std::atomic<int> g_active{0};
static std::atomic<bool> g_lock{false};
static i128 g_sum = 0;
static int64_t g_cnt = 0;

struct Ctx {
    const Col *SD, *DC, *QT, *EP;
    Bounds B;
    int64_t N, BR;
    const int32_t* blocks;   // candidate blocks: block*2 + (date check needed)
    int nt;
    bool fast, mul32;
    Range* ranges;
    char* stacks;
    size_t stack_size;
};
static Ctx G;

// owner takes from the front of its range, thieves from the back (keeps each thread's blocks contiguous)
static inline int64_t take_front(Range& r) {
    uint64_t v = r.lohi.load(std::memory_order_acquire);
    for (;;) {
        uint32_t lo = (uint32_t)(v >> 32), hi = (uint32_t)v;
        if (lo >= hi) return -1;
        if (r.lohi.compare_exchange_weak(v, ((uint64_t)(lo + 1) << 32) | hi, std::memory_order_acq_rel, std::memory_order_acquire)) return lo;
    }
}
static inline int64_t take_back(Range& r) {
    uint64_t v = r.lohi.load(std::memory_order_acquire);
    for (;;) {
        uint32_t lo = (uint32_t)(v >> 32), hi = (uint32_t)v;
        if (lo >= hi) return -1;
        if (r.lohi.compare_exchange_weak(v, ((uint64_t)lo << 32) | (hi - 1), std::memory_order_acq_rel, std::memory_order_acquire)) return hi - 1;
    }
}

static void process_block(int64_t k, __m512i& acc, i128& sum, int64_t& cnt) {
    const Ctx& c = G;
    int64_t blk = c.blocks[k] >> 1;
    bool chk = c.blocks[k] & 1;
    int64_t b = blk * c.BR, e = std::min(c.N, b + c.BR);
    if (c.fast) {
        const int16_t* sd = (const int16_t*)c.SD->v + b;
        const int8_t* dc = (const int8_t*)c.DC->v + b;
        const int16_t* qt = (const int16_t*)c.QT->v + b;
        const int32_t* ep = (const int32_t*)c.EP->v + b;
        int64_t n = e - b;
        if (chk) {
            if (c.mul32) kernel_fast<true, true>(sd, dc, qt, ep, n, c.B, acc, cnt);
            else kernel_fast<true, false>(sd, dc, qt, ep, n, c.B, acc, cnt);
        } else {
            if (c.mul32) kernel_fast<false, true>(sd, dc, qt, ep, n, c.B, acc, cnt);
            else kernel_fast<false, false>(sd, dc, qt, ep, n, c.B, acc, cnt);
        }
    } else {
        kernel_generic(*c.SD, *c.DC, *c.QT, *c.EP, b, e, c.B, sum, cnt);
    }
}

// Thread start-up (~10 us per pthread_create here) is overlapped with catalog parsing and planning: right
// after argument parsing main starts thread 1, and thread t >= 1 starts 2t and 2t+1 (binary tree) up to
// g_P-1, then waits for the plan (g_go). Threads with t >= G.nt (fewer blocks than expected) just return.
static int g_P = 1;
static std::atomic<int> g_go{0};          // 0: planning, 1: plan published in G
static std::atomic<int> g_sleepers{0};

static void spawn(int t);
static void run_work(int t);

static void* thread_main(void* arg) {
    const int t = (int)(intptr_t)arg;
    for (int ch = 2 * t; ch <= 2 * t + 1; ch++) if (ch < g_P) spawn(ch);
    for (int i = 0; i < 20000 && g_go.load(std::memory_order_acquire) == 0; i++) _mm_pause();
    if (g_go.load(std::memory_order_acquire) == 0) {
        g_sleepers.fetch_add(1, std::memory_order_seq_cst);
        while (g_go.load(std::memory_order_seq_cst) == 0)
            syscall(SYS_futex, (int*)&g_go, FUTEX_WAIT_PRIVATE, 0, nullptr, nullptr, 0);
    }
    if (t < G.nt) run_work(t);
    return nullptr;
}

static void run_work(int t) {
    g_active.fetch_add(1, std::memory_order_seq_cst);
    __m512i acc = _mm512_setzero_si512();
    i128 sum = 0;
    int64_t cnt = 0;
    int64_t k;
    while ((k = take_front(G.ranges[t])) >= 0) process_block(k, acc, sum, cnt);
    for (int j = 1; j < G.nt; j++) {                  // steal from the back of the others' ranges
        Range& r = G.ranges[(t + j) % G.nt];
        while ((k = take_back(r)) >= 0) process_block(k, acc, sum, cnt);
    }
    alignas(64) int64_t lanes[8];
    _mm512_store_si512((void*)lanes, acc);
    for (int j = 0; j < 8; j++) sum += lanes[j];
    if (cnt) {
        while (g_lock.exchange(true, std::memory_order_acquire)) _mm_pause();
        g_sum += sum;
        g_cnt += cnt;
        g_lock.store(false, std::memory_order_release);
    }
    g_active.fetch_sub(1, std::memory_order_seq_cst);
}

static void spawn(int t) {
    pthread_attr_t a;
    pthread_attr_init(&a);
    pthread_attr_setstack(&a, G.stacks + (size_t)(t - 1) * G.stack_size, G.stack_size);
    pthread_attr_setdetachstate(&a, PTHREAD_CREATE_DETACHED);
    pthread_t id;
    if (pthread_create(&id, &a, thread_main, (void*)(intptr_t)t) != 0) {
        // could not start a thread: its range is simply stolen by the others (still correct)
    }
    pthread_attr_destroy(&a);
}

int main(int argc, char** argv) {
    if (argc != 8) {
        std::fprintf(stderr, "usage: %s <store_dir> <num_threads> <date_from> <date_to> <disc_lo> <disc_hi> <qty_bound>\n", argv[0]);
        return 2;
    }
    int nthreads = std::atoi(argv[2]);
    if (nthreads < 1) nthreads = 1;
    if (nthreads > 1024) nthreads = 1024;
    const int64_t A = parse_date(argv[3]), Bd = parse_date(argv[4]);
    const int64_t C3 = parse_dec2(argv[5]), C4 = parse_dec2(argv[6]), Q5 = parse_dec2(argv[7]);
    PROF("args");

    // Thread count: at most MAXT (the scan is memory-bandwidth / page-mapping bound and measured fastest with
    // 8-12 threads on SF1 and SF10, 1 month .. 7 years; 32 threads were 10-30% slower than 12) and at most
    // one per MINB candidate blocks (decided after planning; surplus pre-started threads just exit).
    int64_t minb = 6, maxt = 12;
#ifdef Q06_PROF
    if (getenv("MINB")) minb = atoi(getenv("MINB"));
    if (getenv("MAXT")) maxt = atoi(getenv("MAXT"));
#endif
    g_P = (int)std::min<int64_t>(nthreads, maxt);
    if (A >= Bd || C3 > C4) g_P = 1;   // empty by the parameters alone: no threads needed
    if (g_P > 1) {
        G.stack_size = 256 * 1024;
        void* st = mmap(nullptr, G.stack_size * (size_t)(g_P - 1), PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
        if (st == MAP_FAILED) g_P = 1;
        else { G.stacks = (char*)st; spawn(1); }
    }

    static Lineitem L;
    L.open(argv[1]);
    Col &SD = L.cols[0], &DC = L.cols[1], &QT = L.cols[2], &EP = L.cols[3];
    PL_DECIDE("minmax.l_shipdate", SD.has_min && SD.has_max);
    PL_DECIDE("minmax.l_discount", DC.has_min && DC.has_max);
    PL_DECIDE("minmax.l_quantity", QT.has_min && QT.has_max);
    const int64_t N = L.rows;
    PROF("store");

    // Clamp every bound to the column's recorded [min,max] (fact); an empty clamped range => empty result.
    Bounds B;
    bool empty = N == 0 || A == POS_INF || Bd == NEG_INF;
    B.dlo = std::max(A, SD.min);
    B.dhi = (Bd == POS_INF) ? SD.max : std::min(Bd - 1, SD.max);
    B.clo = std::max(C3, DC.min);
    B.chi = std::min(C4, DC.max);
    B.qhi = std::min(Q5 - 1, QT.max);   // l_quantity < Q5  <=>  q <= Q5-1 (integers in hundredths)
    if (B.dlo > B.dhi || B.clo > B.chi || B.qhi < QT.min) empty = true;
    if (empty) { PL_FAST("plan.empty_result_shortcut"); finish(0, 0); }

    // Bound on |ep * disc| of a qualifying row and on the whole sum (decides accumulator widths).
    auto iabs = [](int64_t v) { return v < 0 ? -(i128)v : (i128)v; };
    const i128 maxprod = std::max(iabs(EP.min), iabs(EP.max)) * std::max(iabs(B.clo), iabs(B.chi));
    const bool fits64 = maxprod < ((i128)1 << 62) && maxprod * (i128)N < ((i128)1 << 62);
    bool mul32 = maxprod < ((i128)1 << 31);
    bool fast = SD.width == 2 && DC.width == 1 && QT.width == 2 && EP.width == 4 && fits64;
#ifdef TEST_FORCE_GENERIC   // test builds only: exercise the fallback paths on the development store
    fast = false;
#endif
#ifdef TEST_FORCE_MUL64
    mul32 = false;
#endif

    { const bool pl_w = SD.width == 2 && DC.width == 1 && QT.width == 2 && EP.width == 4;
      PL_DECIDE("col_widths", pl_w);
      if (pl_w) { PL_DECIDE("minmax.arith_bound", fits64); if (fast) PL_DECIDE("minmax.product_fits_int32", mul32); } }
    // Candidate blocks from the zone maps (exact per-block min/max). A zone map is consulted only if its
    // predicate does not cover the column's whole [min,max] (otherwise it cannot exclude a block).
    const int64_t BR = L.block;
    const int64_t nb = (N + BR - 1) / BR;
#ifdef TEST_NO_ZONES
    SD.has_zone = DC.has_zone = QT.has_zone = false;
#endif
    const bool zsd = L.map_zone(SD);   // l_shipdate: also tells which blocks need no date test
    const bool zdc = (B.clo > DC.min || B.chi < DC.max) && L.map_zone(DC);
    const bool zqt = (B.qhi < QT.max) && L.map_zone(QT);
    PL_DECIDE("zone.l_shipdate", zsd);
    if (B.clo > DC.min || B.chi < DC.max) PL_DECIDE("zone.l_discount", zdc);
    if (B.qhi < QT.max) PL_DECIDE("zone.l_quantity", zqt);
    std::vector<int32_t> blocks;
    blocks.reserve((size_t)nb);
    for (int64_t b = 0; b < nb; b++) {
        bool full = false;
        if (zsd) {
            int64_t smin = SD.zone_min(b), smax = SD.zone_max(b);
            if (smax < B.dlo || smin > B.dhi) continue;
            full = smin >= B.dlo && smax <= B.dhi;
        }
        if (zdc && (DC.zone_max(b) < B.clo || DC.zone_min(b) > B.chi)) continue;
        if (zqt && QT.zone_min(b) > B.qhi) continue;
        blocks.push_back((int32_t)(b * 2 + (full ? 0 : 1)));
    }
    const int64_t nc = (int64_t)blocks.size();
    if (nc == 0) { PL_FAST("plan.empty_result_shortcut"); finish(0, 0); }
    PROF("plan");

    int nt = (int)std::min<int64_t>(g_P, std::max<int64_t>(1, nc / minb));
    G.SD = &SD; G.DC = &DC; G.QT = &QT; G.EP = &EP;
    G.B = B; G.N = N; G.BR = BR; G.blocks = blocks.data(); G.nt = nt; G.fast = fast; G.mul32 = mul32;
    std::vector<Range> ranges((size_t)nt);
    for (int t = 0; t < nt; t++) {
        uint64_t lo = (uint64_t)(nc * t / nt), hi = (uint64_t)(nc * (t + 1) / nt);
        ranges[t].lohi.store((lo << 32) | hi, std::memory_order_relaxed);
    }
    G.ranges = ranges.data();
    if (g_P > 1) {
        g_go.store(1, std::memory_order_seq_cst);
        if (g_sleepers.load(std::memory_order_seq_cst) > 0)
            syscall(SYS_futex, (int*)&g_go, FUTEX_WAKE_PRIVATE, INT32_MAX, nullptr, nullptr, 0);
    }
    run_work(0);                            // returns only after every range was found empty
    while (g_active.load(std::memory_order_seq_cst) != 0) _mm_pause();
    while (g_lock.exchange(true, std::memory_order_acquire)) _mm_pause();
    i128 sum = g_sum;
    int64_t cnt = g_cnt;
    PROF("scan");
    finish(sum, cnt);
}
