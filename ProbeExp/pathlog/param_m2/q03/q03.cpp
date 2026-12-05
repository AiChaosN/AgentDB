// q03.cpp -- AgentDB parameterized Q3 (shipping priority), computed directly from the columnar store.
//
//   ./q03 <store_dir> <num_threads> <segment> <order_date_bound> <ship_date_bound>
//
//   SELECT l_orderkey, sum(l_extendedprice*(1-l_discount)) AS revenue, o_orderdate, o_shippriority
//   FROM customer, orders, lineitem
//   WHERE c_mktsegment = $1 AND c_custkey = o_custkey AND l_orderkey = o_orderkey
//     AND o_orderdate < $2 AND l_shipdate > $3
//   GROUP BY l_orderkey, o_orderdate, o_shippriority ORDER BY revenue DESC, o_orderdate, l_orderkey LIMIT 10
//
// Fast path (taken only when every store fact it needs is recorded in <store>/catalog.txt, see REPORT.md):
//   orders is sorted by o_orderdate -> the orders that can contribute are one contiguous row range, found by
//   binary search; each orders row is one group; its lineitems are the contiguous range given by orders.li_offsets;
//   the customer of an order is o_custkey_row.  No hash table.
// General path (any fact missing): hash join on the key columns.
//
// The catalog is parsed by a small reader of our own (same grammar as store.h) that maps only the ~10 files this
// query needs: the whole query takes a few hundred microseconds, so opening all ~150 files of the store with
// adb::Store would cost more than the query itself.
#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstdarg>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <fcntl.h>
#include <pthread.h>
#include <sched.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#if defined(__AVX512F__) && defined(__AVX512BW__) && defined(__AVX512VL__) && defined(__AVX512DQ__)
#include <immintrin.h>
#define HAVE_AVX512 1
#else
#define HAVE_AVX512 0
#endif

typedef __int128 i128;
#include "../../pathlog.h"   // [pathlog] instrumentation: PATH lines on stderr

[[noreturn]] static void die(int code, const char* fmt, ...) {
    va_list ap; va_start(ap, fmt); vfprintf(stderr, fmt, ap); va_end(ap); fputc('\n', stderr);
    _exit(code);
}

#ifdef TIMING   // development only: stage times on stderr
static double now_us() { timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec * 1e6 + t.tv_nsec * 1e-3; }
static double T0;
#define STAGE(name) fprintf(stderr, "%s %.1f us\n", name, now_us() - T0)
#else
#define STAGE(name) ((void)0)
#endif

// ------------------------------------------------------------------------------------------------------------
// Minimal catalog reader (grammar of CATALOG.md section 7)
// ------------------------------------------------------------------------------------------------------------
enum Enc { E_INT, E_CHAR1, E_DICT, E_STR, E_FIXSTR, E_NONE };

struct Col {
    const char* table = ""; const char* name = "";
    bool present = false, mapped = false;
    Enc enc = E_NONE;
    int width = 0;
    int64_t n = -1, min = 0, max = 0;
    bool has_min = false, has_max = false, sorted = false;
    const uint8_t* v = nullptr; size_t vbytes = 0;      // values
    const uint8_t* o = nullptr;                          // Str offsets
    uint32_t dict_n = 0; const uint32_t* dict_off = nullptr; const char* dict_bytes = nullptr;

    inline int64_t get(int64_t i) const {
        switch (enc) {
            case E_INT:
                switch (width) {
                    case 1: return ((const int8_t*)v)[i];
                    case 2: return ((const int16_t*)v)[i];
                    case 4: return ((const int32_t*)v)[i];
                    default: return ((const int64_t*)v)[i];
                }
            case E_CHAR1: return v[i];
            default: return width == 1 ? (int64_t)v[i] : (int64_t)((const uint16_t*)v)[i];   // dict code
        }
    }
    std::string_view dict_value(uint32_t c) const { return std::string_view(dict_bytes + dict_off[c], dict_off[c + 1] - dict_off[c]); }
    std::string_view str(int64_t i) const {
        switch (enc) {
            case E_CHAR1: return std::string_view((const char*)v + i, 1);
            case E_DICT: return dict_value((uint32_t)get(i));
            case E_FIXSTR: return std::string_view((const char*)v + (size_t)i * width, (size_t)width);
            default: {
                if (width == 4) { auto p = (const uint32_t*)o; return std::string_view((const char*)v + p[i], p[i + 1] - p[i]); }
                auto p = (const uint64_t*)o; return std::string_view((const char*)v + p[i], (size_t)(p[i + 1] - p[i]));
            }
        }
    }
};

enum { C_MKT, C_CUSTKEY, O_ORDERKEY, O_CUSTKEY, O_ORDERDATE, O_SHIPPRIO, O_CUSTROW, O_LIOFF,
       L_ORDERKEY, L_EP, L_DISC, L_SHIP, NCOLS };
enum { T_CUSTOMER, T_ORDERS, T_LINEITEM, NTABLES };
static const char* const TABLES[NTABLES] = {"customer", "orders", "lineitem"};
static const struct { int table; const char* name; } WANT[NCOLS] = {
    {T_CUSTOMER, "c_mktsegment"}, {T_CUSTOMER, "c_custkey"},
    {T_ORDERS, "o_orderkey"}, {T_ORDERS, "o_custkey"}, {T_ORDERS, "o_orderdate"}, {T_ORDERS, "o_shippriority"},
    {T_ORDERS, "o_custkey_row"}, {T_ORDERS, "li_offsets"},
    {T_LINEITEM, "l_orderkey"}, {T_LINEITEM, "l_extendedprice"}, {T_LINEITEM, "l_discount"}, {T_LINEITEM, "l_shipdate"}};

struct Fact { int table; std::string_view key, val; };

struct Catalog {
    int dfd = -1;
    std::vector<char> text;
    Col cols[NCOLS];
    std::vector<Fact> facts;
    int64_t rows[NTABLES] = {-1, -1, -1};

    std::string_view fact(int t, std::string_view k) const {
        for (auto& f : facts) if (f.table == t && f.key == k) return f.val;
        return {};
    }
    bool fact_true(int t, std::string_view k) const { return fact(t, k) == "1"; }

    static int64_t to_i64(std::string_view s) {
        bool neg = false; size_t i = 0; int64_t r = 0;
        if (i < s.size() && (s[i] == '-' || s[i] == '+')) { neg = s[i] == '-'; i++; }
        for (; i < s.size() && s[i] >= '0' && s[i] <= '9'; i++) r = r * 10 + (s[i] - '0');
        return neg ? -r : r;
    }
    static bool blank(char c) { return c == ' ' || c == '\t' || c == '\r'; }
    static std::string_view next_tok(std::string_view line, size_t& i) {
        while (i < line.size() && blank(line[i])) i++;
        size_t j = i;
        while (j < line.size() && !blank(line[j])) j++;
        std::string_view t = line.substr(i, j - i);
        i = j;
        return t;
    }
    static int table_id(std::string_view t) {
        for (int k = 0; k < NTABLES; k++) if (t == TABLES[k]) return k;
        return -1;
    }

    void load(const char* dir) {
        dfd = open(dir, O_RDONLY | O_DIRECTORY);
        if (dfd < 0) die(2, "q03: cannot open store directory %s", dir);
        int fd = openat(dfd, "catalog.txt", O_RDONLY);
        if (fd < 0) die(2, "q03: cannot open %s/catalog.txt", dir);
        struct stat st; if (fstat(fd, &st) != 0) die(2, "q03: cannot stat catalog.txt");
        text.resize((size_t)st.st_size + 1);
        size_t got = 0;
        while (got < (size_t)st.st_size) {
            ssize_t r = read(fd, text.data() + got, (size_t)st.st_size - got);
            if (r <= 0) die(2, "q03: cannot read catalog.txt");
            got += (size_t)r;
        }
        close(fd);
        text[got] = '\n';
        for (int i = 0; i < NCOLS; i++) { cols[i].table = TABLES[WANT[i].table]; cols[i].name = WANT[i].name; }
        facts.reserve(64);
        const char* p = text.data(); const char* end = p + got;
        while (p < end) {
            const char* e = (const char*)memchr(p, '\n', (size_t)(end - p + 1));
            std::string_view line(p, (size_t)(e - p));
            p = e + 1;
            size_t i = 0;
            std::string_view kind = next_tok(line, i);
            if (kind.empty() || kind[0] == '#') continue;
            const bool is_col = kind == "col" || kind == "rowid" || kind == "aux";
            const bool is_fact = !is_col && kind == "fact";
            if (!is_col && !is_fact && kind != "table") continue;
            const int t = table_id(next_tok(line, i));
            if (t < 0) continue;                       // a table this query does not use
            if (is_fact) {
                std::string_view kv = next_tok(line, i);
                size_t eq = kv.find('=');
                if (eq != std::string_view::npos) facts.push_back(Fact{t, kv.substr(0, eq), kv.substr(eq + 1)});
                continue;
            }
            Col* c = nullptr;
            if (is_col) {
                std::string_view name = next_tok(line, i);
                for (int k = 0; k < NCOLS; k++) if (WANT[k].table == t && name == WANT[k].name) { c = &cols[k]; break; }
                if (!c) continue;                      // a column this query does not use
                c->present = true;
            }
            for (;;) {
                std::string_view kv = next_tok(line, i);
                if (kv.empty()) break;
                size_t eq = kv.find('=');
                if (eq == std::string_view::npos) continue;
                std::string_view key = kv.substr(0, eq), val = kv.substr(eq + 1);
                if (!c) { if (key == "rows") rows[t] = to_i64(val); continue; }
                if (key == "enc") c->enc = val == "int" ? E_INT : val == "char1" ? E_CHAR1 : val == "dict" ? E_DICT : val == "str" ? E_STR : E_FIXSTR;
                else if (key == "width") c->width = (int)to_i64(val);
                else if (key == "n") c->n = to_i64(val);
                else if (key == "min") { c->min = to_i64(val); c->has_min = true; }
                else if (key == "max") { c->max = to_i64(val); c->has_max = true; }
                else if (key == "sorted") c->sorted = val == "1";
            }
        }
        for (int i = 0; i < NCOLS; i++) if (cols[i].present && cols[i].n < 0) cols[i].n = rows[WANT[i].table];
    }

    const uint8_t* map_file(const Col& c, const char* ext, size_t expect, size_t* size_out) const {
        char rel[160];
        snprintf(rel, sizeof rel, "%s/%s%s", c.table, c.name, ext);
        int fd = openat(dfd, rel, O_RDONLY);
        if (fd < 0) die(2, "q03: cannot open %s", rel);
        struct stat st; if (fstat(fd, &st) != 0) die(2, "q03: cannot stat %s", rel);
        size_t n = (size_t)st.st_size;
        if (expect != (size_t)-1 && n != expect) die(2, "q03: %s has size %zu, expected %zu", rel, n, expect);
        if (size_out) *size_out = n;
        if (n == 0) { close(fd); static const uint64_t zero[2] = {0, 0}; return (const uint8_t*)zero; }
        void* p = mmap(nullptr, n, PROT_READ, MAP_SHARED, fd, 0);
        close(fd);
        if (p == MAP_FAILED) die(2, "q03: mmap %s failed", rel);
        return (const uint8_t*)p;
    }
    // Map the files of one column (idempotent).
    void map(int ci) {
        Col& c = cols[ci];
        if (c.mapped) return;
        if (!c.present || c.n < 0) die(2, "q03: column %s.%s missing from catalog", c.table, c.name);
        switch (c.enc) {
            case E_INT: case E_CHAR1: case E_FIXSTR:
                c.v = map_file(c, ".v", (size_t)c.n * (size_t)c.width, &c.vbytes); break;
            case E_DICT: {
                c.v = map_file(c, ".v", (size_t)c.n * (size_t)c.width, &c.vbytes);
                auto d = (const uint32_t*)map_file(c, ".d", (size_t)-1, nullptr);
                c.dict_n = d[0]; c.dict_off = d + 1; c.dict_bytes = (const char*)(d + 2 + c.dict_n);
                break;
            }
            case E_STR:
                c.o = map_file(c, ".o", (size_t)(c.n + 1) * (size_t)c.width, nullptr);
                c.v = map_file(c, ".v", (size_t)-1, &c.vbytes); break;
            default: die(2, "q03: column %s.%s has no encoding", c.table, c.name);
        }
        c.mapped = true;
    }
};

// ------------------------------------------------------------------------------------------------------------
// Parameters
// ------------------------------------------------------------------------------------------------------------
static int64_t days_from_civil(int64_t y, unsigned m, unsigned d) {
    y -= m <= 2;
    const int64_t era = (y >= 0 ? y : y - 399) / 400;
    const unsigned yoe = (unsigned)(y - era * 400);
    const unsigned doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
    const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    return era * 146097 + (int64_t)doe - 719468;
}
static void civil_from_days(int64_t z, int64_t& y, unsigned& m, unsigned& d) {
    z += 719468;
    const int64_t era = (z >= 0 ? z : z - 146096) / 146097;
    const unsigned doe = (unsigned)(z - era * 146097);
    const unsigned yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    y = (int64_t)yoe + era * 400;
    const unsigned doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    const unsigned mp = (5 * doy + 2) / 153;
    d = doy - (153 * mp + 2) / 5 + 1;
    m = mp + (mp < 10 ? 3 : -9);
    y += (m <= 2);
}
// "YYYY-MM-DD" (also accepts 1-digit month/day and surrounding blanks, like DuckDB's cast). Exits on bad input.
static int64_t parse_date(const char* s, const char* what) {
    const char* p = s;
    while (*p == ' ') p++;
    auto num = [&](int maxd, int64_t& out) -> bool {
        int nd = 0; out = 0;
        while (*p >= '0' && *p <= '9' && nd < maxd) { out = out * 10 + (*p - '0'); p++; nd++; }
        return nd > 0;
    };
    int64_t y, m, d;
    bool ok = num(9, y) && *p == '-' && (p++, num(2, m)) && *p == '-' && (p++, num(2, d));
    while (ok && *p == ' ') p++;
    if (ok && *p != 0) ok = false;
    if (ok) {
        static const int dm[12] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
        bool leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
        ok = m >= 1 && m <= 12 && d >= 1 && d <= dm[m - 1] + ((m == 2 && leap) ? 1 : 0);
    }
    if (!ok) die(2, "q03: parameter %s: '%s' is not a date (YYYY-MM-DD)", what, s);
    return days_from_civil(y, (unsigned)m, (unsigned)d);
}

// ------------------------------------------------------------------------------------------------------------
// Output: rows ordered by (revenue DESC, o_orderdate ASC, l_orderkey ASC), first 10
// ------------------------------------------------------------------------------------------------------------
static const int K = 10;
struct Ent { i128 rev; int64_t date, key, prio; };
static inline bool better(const Ent& a, const Ent& b) {
    if (a.rev != b.rev) return a.rev > b.rev;
    if (a.date != b.date) return a.date < b.date;
    return a.key < b.key;
}
static void append_i128(std::string& out, i128 v) {
    char buf[48]; int n = 0;
    bool neg = v < 0;
    unsigned __int128 u = neg ? (unsigned __int128)0 - (unsigned __int128)v : (unsigned __int128)v;
    do { buf[n++] = char('0' + (int)(u % 10)); u /= 10; } while (u);
    if (neg) out.push_back('-');
    while (n) out.push_back(buf[--n]);
}
static void emit(std::vector<Ent>& all) {
    if (all.size() > (size_t)K) { std::partial_sort(all.begin(), all.begin() + K, all.end(), better); all.resize(K); }
    else std::sort(all.begin(), all.end(), better);
    std::string out;
    out.reserve(640);
    for (auto& x : all) {
        append_i128(out, x.key); out.push_back('|');
        bool neg = x.rev < 0;                                   // revenue is in units of 1/10000
        unsigned __int128 u = neg ? (unsigned __int128)0 - (unsigned __int128)x.rev : (unsigned __int128)x.rev;
        if (neg) out.push_back('-');
        append_i128(out, (i128)(u / 10000));
        unsigned f = (unsigned)(u % 10000);
        out.push_back('.');
        out.push_back(char('0' + f / 1000)); out.push_back(char('0' + f / 100 % 10));
        out.push_back(char('0' + f / 10 % 10)); out.push_back(char('0' + f % 10));
        out.push_back('|');
        int64_t y; unsigned m, d; civil_from_days(x.date, y, m, d);
        char db[40]; snprintf(db, sizeof db, "%04lld-%02u-%02u", (long long)y, m, d);
        out += db; out.push_back('|');
        append_i128(out, x.prio); out.push_back('\n');
    }
    size_t off = 0;
    while (off < out.size()) {
        ssize_t r = write(1, out.data() + off, out.size() - off);
        if (r <= 0) _exit(4);
        off += (size_t)r;
    }
}

// ------------------------------------------------------------------------------------------------------------
// Segment predicate -> one byte per customer row.  Returns false if no customer can match.
// On success: seg[row] == code  <=>  c_mktsegment(row) = $1, and seg is readable 3 bytes past its end.
// ------------------------------------------------------------------------------------------------------------
static bool segment_bytes(Catalog& cat, std::string_view want, const uint8_t*& seg, uint32_t& code, std::vector<uint8_t>& own) {
    cat.map(C_MKT);
    const Col& c = cat.cols[C_MKT];
    PL_DECIDE("enc.c_mktsegment", c.enc == E_DICT);
    const int64_t n = c.n;
    auto padded_ok = [&](size_t bytes) {       // the tail of the last mapped page is readable (zero)
#ifdef TEST_OWN_SEG
        return false;
#endif
        size_t r = bytes & 4095; return r != 0 && 4096 - r >= 3;
    };
    if (c.enc == E_DICT) {
        // linear scan of the dictionary: no assumption about its order or about duplicates
        int64_t first = -1; int64_t nmatch = 0;
        for (uint32_t k = 0; k < c.dict_n; k++) if (c.dict_value(k) == want) { if (first < 0) first = k; nmatch++; }
        if (nmatch == 0) return false;
        if (nmatch == 1 && c.width == 1 && padded_ok(c.vbytes)) { seg = c.v; code = (uint32_t)first; return true; }
        own.assign((size_t)n + 64, 0);
        for (int64_t i = 0; i < n; i++) own[i] = c.dict_value((uint32_t)c.get(i)) == want;
    } else if (c.enc == E_CHAR1) {
        if (want.size() != 1) return false;
        if (padded_ok(c.vbytes)) { seg = c.v; code = (uint8_t)want[0]; return true; }
        own.assign((size_t)n + 64, 0);
        for (int64_t i = 0; i < n; i++) own[i] = c.v[i] == (uint8_t)want[0];
    } else if (c.enc == E_STR || c.enc == E_FIXSTR) {
        own.assign((size_t)n + 64, 0);
        bool any = false;
        for (int64_t i = 0; i < n; i++) { bool m = c.str(i) == want; own[i] = m; any |= m; }
        if (!any) return false;
    } else die(2, "q03: c_mktsegment is not a string column");
    seg = own.data(); code = 1;
    return true;
}

// ------------------------------------------------------------------------------------------------------------
// Fast path
// ------------------------------------------------------------------------------------------------------------
#ifndef MORSEL_ROWS
#define MORSEL_ROWS 4096                 // orders rows per morsel
#endif
#ifndef TCOEF
#define TCOEF 0.4                        // threads = TCOEF * (orders rows in range)^(1/4)
#endif
#ifndef PF_DIST
#define PF_DIST 12                       // software prefetch distance (selected orders), <= 16
#endif
static const int64_t MORSEL = MORSEL_ROWS;
static const size_t STACK_BYTES = 256 * 1024;   // per helper thread; a worker needs ~20 KB

struct REnt { i128 rev; int64_t row; };
struct alignas(64) RTop {                 // per-thread top 10 (orders rows)
    REnt e[K]; int n = 0, w = 0;
    int64_t thr = INT64_MIN;              // revenue of the 10th best once full (saturated to int64), else INT64_MIN
};
struct alignas(64) Part { std::atomic<int64_t> next{0}; int64_t end = 0; };   // a contiguous run of morsels

struct Shared;
struct ThreadArg { Shared* S; int tid; };

struct Shared {
    const int32_t* ocr; const int32_t* off; const uint8_t* seg; uint32_t code;
    bool typed;                              // l_shipdate int16, l_extendedprice int32, l_discount int8, sums fit int64
    const int16_t* ship16; const int32_t* ep32; const int8_t* disc8;
    const Col *cship, *cep, *cdisc, *cod, *cokey, *cprio;
    int64_t loRow, midRow, hiRow, d3;
    int64_t morsels;
    int T;                                   // threads allowed (including the main thread) == number of partitions
    Part* parts; RTop* tops; ThreadArg* args; char* stacks;
    alignas(64) std::atomic<int64_t> taken;  // morsels handed out
    std::atomic<int64_t> done;               // morsels completed
};

static inline bool better_row(const Shared& S, const REnt& a, const REnt& b) {
    if (a.rev != b.rev) return a.rev > b.rev;
    const int64_t da = S.cod->get(a.row), db = S.cod->get(b.row);
    if (da != db) return da < db;
    return S.cokey->get(a.row) < S.cokey->get(b.row);
}
__attribute__((noinline)) static void top_offer(const Shared& S, RTop& t, i128 rev, int64_t row) {
    const REnt x{rev, row};
    if (t.n < K) { t.e[t.n++] = x; if (t.n < K) return; }
    else { if (!better_row(S, x, t.e[t.w])) return; t.e[t.w] = x; }
    t.w = 0;
    for (int i = 1; i < K; i++) if (better_row(S, t.e[t.w], t.e[i])) t.w = i;
    const i128 wr = t.e[t.w].rev;
    t.thr = wr > (i128)INT64_MAX ? INT64_MAX : wr < (i128)INT64_MIN ? INT64_MIN : (int64_t)wr;
}

// rows [a,b) -> sel[] = rows whose customer is in the segment. sel needs 16 slack entries after the result.
static inline int filter_orders(const Shared& S, int64_t a, int64_t b, int32_t* sel) {
    const int32_t* ocr = S.ocr; const uint8_t* seg = S.seg; const uint32_t code = S.code;
    int n = 0; int64_t r = a;
#if HAVE_AVX512
    const __m512i vcode = _mm512_set1_epi32((int)code), vff = _mm512_set1_epi32(0xFF), v16 = _mm512_set1_epi32(16);
    __m512i vr = _mm512_add_epi32(_mm512_set1_epi32((int)a), _mm512_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15));
    for (; r + 16 <= b; r += 16) {
        __m512i idx = _mm512_loadu_si512((const void*)(ocr + r));
        __m512i g = _mm512_i32gather_epi32(idx, (const void*)seg, 1);          // 4 bytes at seg+idx: low byte is the value
        __mmask16 k = _mm512_cmpeq_epi32_mask(_mm512_and_si512(g, vff), vcode);
        _mm512_storeu_si512((void*)(sel + n), _mm512_maskz_compress_epi32(k, vr));
        n += _mm_popcnt_u32(k);
        vr = _mm512_add_epi32(vr, v16);
    }
#endif
    for (; r < b; r++) { sel[n] = (int32_t)r; n += (seg[ocr[r]] == code); }
    if (n > 0) for (int k = 0; k < 16; k++) sel[n + k] = sel[n - 1];      // lets the kernels prefetch without a bound test
    return n;
}

#if HAVE_AVX512
// One order = one masked 8-lane step (orders with more than 8 lineitems loop). Exact: ep and (100-disc) fit int32,
// products and sums are 64-bit; run_fast() proves from the recorded value ranges that no sum can overflow.
template <bool CHECK> static inline void sum_typed(const Shared& S, const int32_t* sel, int n, RTop& tk) {
    const int32_t* off = S.off; const int16_t* ship = S.ship16; const int32_t* ep = S.ep32; const int8_t* disc = S.disc8;
    const __m128i vd3 = _mm_set1_epi16((short)S.d3);
    const __m512i v100 = _mm512_set1_epi64(100);
    for (int i = 0; i < n; i++) {
        {
            const int64_t pr = sel[i + PF_DIST];
            const int64_t pj = off[pr], pe = (int64_t)off[pr + 1] - 1;
            _mm_prefetch((const char*)(ep + pj), _MM_HINT_T0); _mm_prefetch((const char*)(ep + pe), _MM_HINT_T0);
            _mm_prefetch((const char*)(disc + pj), _MM_HINT_T0);
            if (CHECK) { _mm_prefetch((const char*)(ship + pj), _MM_HINT_T0); _mm_prefetch((const char*)(ship + pe), _MM_HINT_T0); }
        }
        const int64_t r = sel[i];
        int64_t j = off[r]; int64_t cnt = (int64_t)off[r + 1] - j;
        if (cnt <= 0) continue;
        __m512i acc = _mm512_setzero_si512(); unsigned any = 0;
        do {
            const __mmask8 k = cnt >= 8 ? (__mmask8)0xFF : (__mmask8)((1u << cnt) - 1);
            __mmask8 kq = k;
            if (CHECK) kq = _mm_mask_cmpgt_epi16_mask(k, _mm_maskz_loadu_epi16(k, (const void*)(ship + j)), vd3);
            const __m256i e = _mm256_maskz_loadu_epi32(kq, (const void*)(ep + j));
            const __m128i d = _mm_maskz_loadu_epi8((__mmask16)kq, (const void*)(disc + j));
            const __m512i p = _mm512_mul_epi32(_mm512_cvtepi32_epi64(e), _mm512_sub_epi64(v100, _mm512_cvtepi8_epi64(d)));
            acc = _mm512_add_epi64(acc, p); any |= kq;
            j += 8; cnt -= 8;
        } while (cnt > 0);
        const int64_t rev = _mm512_reduce_add_epi64(acc);
        if (any && rev >= tk.thr) top_offer(S, tk, rev, r);      // any: the order has at least one qualifying lineitem
    }
}
#endif

// Any integer widths, 128-bit sums.
template <bool CHECK> static inline void sum_generic(const Shared& S, const int32_t* sel, int n, RTop& tk) {
    const int32_t* off = S.off; const Col& ship = *S.cship; const Col& ep = *S.cep; const Col& disc = *S.cdisc;
    for (int i = 0; i < n; i++) {
        const int64_t r = sel[i];
        i128 s = 0; bool any = false;
        for (int64_t j = off[r], e = off[r + 1]; j < e; j++) {
            if (CHECK && !(ship.get(j) > S.d3)) continue;
            s += (i128)ep.get(j) * (i128)(100 - disc.get(j)); any = true;
        }
        if (any) top_offer(S, tk, s, r);
    }
}

static inline void process_morsel(const Shared& S, int64_t m, int32_t* sel, RTop& tk) {
    const int64_t a = S.loRow + m * MORSEL, b = std::min(a + MORSEL, S.hiRow);
    if (a < S.midRow) {             // orders whose lineitems may ship on either side of $3
        int n = filter_orders(S, a, std::min(b, S.midRow), sel);
#if HAVE_AVX512
        if (S.typed) sum_typed<true>(S, sel, n, tk); else
#endif
        sum_generic<true>(S, sel, n, tk);
    }
    if (b > S.midRow) {             // orders all of whose lineitems ship after $3
        int n = filter_orders(S, std::max(a, S.midRow), b, sel);
#if HAVE_AVX512
        if (S.typed) sum_typed<false>(S, sel, n, tk); else
#endif
        sum_generic<false>(S, sel, n, tk);
    }
}

// Each thread owns one contiguous partition of the morsels (keeps its page faults and cache misses apart from
// the others'), then helps with the partitions of the others (threads that start late or not at all).
static void worker(Shared& S, int tid) {
    RTop& tk = S.tops[tid];
    int32_t sel[MORSEL + 16];
    const int P = S.T;
    for (int k = 0; k < P; k++) {
        Part& pt = S.parts[tid + k < P ? tid + k : tid + k - P];
        for (;;) {
            if (pt.next.load(std::memory_order_relaxed) >= pt.end) break;
            const int64_t m = pt.next.fetch_add(1, std::memory_order_relaxed);
            if (m >= pt.end) break;
            S.taken.fetch_add(1, std::memory_order_relaxed);
            process_morsel(S, m, sel, tk);
            S.done.fetch_add(1, std::memory_order_release);
        }
    }
}

// Threads are started as a binary tree (thread t starts 2t+1 and 2t+2) so that all of them are running after
// ~log2(T) thread-creation times; nobody starts a thread once every morsel has been handed out.
static void* thread_main(void* p);
static void spawn_children(Shared& S, int tid) {
    for (int c = 2 * tid + 1; c <= 2 * tid + 2 && c < S.T; c++) {
        if (S.taken.load(std::memory_order_relaxed) >= S.morsels) return;
        pthread_attr_t at;
        if (pthread_attr_init(&at) != 0) return;
        pthread_t th;
        if (pthread_attr_setstack(&at, S.stacks + (size_t)(c - 1) * STACK_BYTES, STACK_BYTES) == 0)
            (void)pthread_create(&th, &at, thread_main, &S.args[c]);     // on failure the others simply do the work
        pthread_attr_destroy(&at);
    }
}
static void* thread_main(void* p) {
    auto a = (ThreadArg*)p;
    spawn_children(*a->S, a->tid);
    worker(*a->S, a->tid);
    return nullptr;
}

static int64_t lower_bound_col(const Col& c, int64_t n, int64_t v) {    // first row with value >= v
    int64_t a = 0, b = n;
    while (a < b) { int64_t m = a + (b - a) / 2; if (c.get(m) < v) a = m + 1; else b = m; }
    return a;
}

// Every fact the fast path relies on, as recorded in this store's catalog.
static bool fast_path_ok(const Catalog& cat) {
    const Col* c = cat.cols;
    const int64_t NC = cat.rows[T_CUSTOMER], NO = cat.rows[T_ORDERS], NL = cat.rows[T_LINEITEM];
    if (NC < 0 || NO < 0 || NL < 0 || NC >= INT32_MAX || NO >= INT32_MAX || NL >= INT32_MAX) { PL_GENERAL("format.table_rows"); return false; }
    // lineitems of orders row r are exactly rows [li_offsets[r], li_offsets[r+1])
    if (!PL_DECIDE("li_offsets", cat.fact_true(T_ORDERS, "li_offsets")) || !PL_DECIDE("clustered_by_order", cat.fact_true(T_LINEITEM, "clustered_by_order"))) return false;
    if (!PL_DECIDE("fk_valid.l_orderkey", cat.fact_true(T_LINEITEM, "fk_valid.l_orderkey"))) return false;
    // o_custkey_row is the customer row of every order
    if (!PL_DECIDE("fk_valid.o_custkey", cat.fact_true(T_ORDERS, "fk_valid.o_custkey")) || !PL_DECIDE("fk_rowid.o_custkey", !(cat.fact(T_ORDERS, "fk_rowid.o_custkey") != "o_custkey_row"))) return false;
    // one orders row per o_orderkey (= one group), one customer row per c_custkey (= one join partner)
    if (!PL_DECIDE("pk_unique.orders", !(!cat.fact_true(T_ORDERS, "pk_unique") || cat.fact(T_ORDERS, "pk") != "o_orderkey"))) return false;
    if (!PL_DECIDE("pk_unique.customer", !(!cat.fact_true(T_CUSTOMER, "pk_unique") || cat.fact(T_CUSTOMER, "pk") != "c_custkey"))) return false;
    for (int i : {C_MKT, O_ORDERKEY, O_ORDERDATE, O_SHIPPRIO, O_CUSTROW, O_LIOFF, L_EP, L_DISC, L_SHIP}) if (!c[i].present) { PL_GENERAL("format.columns"); return false; }
    for (int i : {O_ORDERKEY, O_ORDERDATE, O_SHIPPRIO, O_CUSTROW, O_LIOFF, L_EP, L_DISC, L_SHIP})
        if (c[i].enc != E_INT || (c[i].width != 1 && c[i].width != 2 && c[i].width != 4 && c[i].width != 8)) { PL_GENERAL("format.columns"); return false; }
    if (c[C_MKT].n != NC) { PL_GENERAL("format.columns"); return false; }
    for (int i : {O_ORDERKEY, O_ORDERDATE, O_SHIPPRIO, O_CUSTROW}) if (c[i].n != NO) { PL_GENERAL("format.columns"); return false; }
    for (int i : {L_EP, L_DISC, L_SHIP}) if (c[i].n != NL) { PL_GENERAL("format.columns"); return false; }
    if (!PL_DECIDE("sorted.o_orderdate", c[O_ORDERDATE].sorted)) return false;                                   // date range = row range
    if (c[O_CUSTROW].width != 4) { PL_GENERAL("format.rowid_int32"); return false; }
    if (c[O_CUSTROW].has_min && c[O_CUSTROW].min < 0) { PL_GENERAL("minmax.o_custkey_row"); return false; }
    if (c[O_CUSTROW].has_max && c[O_CUSTROW].max >= NC) { PL_GENERAL("minmax.o_custkey_row"); return false; }
    PL_FAST("minmax.o_custkey_row");
    if (c[O_LIOFF].width != 4 || c[O_LIOFF].n != NO + 1 || !c[O_LIOFF].sorted) { PL_GENERAL("format.li_offsets_layout"); return false; }
    if (c[O_LIOFF].has_min && c[O_LIOFF].min < 0) { PL_GENERAL("minmax.li_offsets"); return false; }
    if (c[O_LIOFF].has_max && c[O_LIOFF].max > NL) { PL_GENERAL("minmax.li_offsets"); return false; }
    PL_FAST("minmax.li_offsets");
    return true;
}

static void run_fast(Catalog& cat, int nthreads, std::string_view segment, int64_t d2, int64_t d3) {
    Col* c = cat.cols;
    const int64_t NO = cat.rows[T_ORDERS], NL = cat.rows[T_LINEITEM];
    std::vector<Ent> all;
    if (NO == 0 || NL == 0 || cat.rows[T_CUSTOMER] == 0) { emit(all); return; }

    // --- l_shipdate > d3: nothing / everything, from the recorded value range and the storage type
    const Col& ship = c[L_SHIP];
    const Col& od = c[O_ORDERDATE];
    PL_DECIDE("minmax.l_shipdate", ship.has_min && ship.has_max);
    PL_DECIDE("minmax.o_orderdate", od.has_min && od.has_max);
    bool none = false, allq = false;
    if (ship.has_max && d3 >= ship.max) none = true;
    if (ship.has_min && d3 < ship.min) allq = true;
    if (ship.width < 8) {
        const int64_t tmax = ((int64_t)1 << (8 * ship.width - 1)) - 1, tmin = -tmax - 1;
        if (d3 >= tmax) none = true;
        if (d3 < tmin) allq = true;
    }
    if (od.has_min && d2 <= od.min) none = true;            // o_orderdate < d2 never holds
    // --- spread fact: every lineitem has slo <= l_shipdate - o_orderdate <= shi
    bool have_spread = false; int64_t slo = 0, shi = 0;
    {
        std::string_view sp = cat.fact(T_LINEITEM, "spread.l_shipdate-o_orderdate");
        size_t comma = sp.find(',');
        if (comma != std::string_view::npos && comma > 0 && comma + 1 < sp.size()) {
            slo = Catalog::to_i64(sp.substr(0, comma)); shi = Catalog::to_i64(sp.substr(comma + 1));
            have_spread = slo <= shi;
        }
    }
#ifdef TEST_NO_SPREAD
    have_spread = false;
#endif
    PL_DECIDE("spread.l_shipdate-o_orderdate", have_spread);
    // an order can contribute only if d3 - shi < o_orderdate < d2
    if (have_spread && !allq) {
        if (d3 - shi + 1 >= d2) none = true;
        if (od.has_max && d3 - shi + 1 > od.max) none = true;
    }
    if (none) { PL_FAST("plan.empty_result_shortcut"); emit(all); return; }

    static Shared S;
    std::vector<uint8_t> own;
    if (!segment_bytes(cat, segment, S.seg, S.code, own)) { PL_FAST("plan.empty_result_shortcut"); emit(all); return; }
    STAGE("segment");

    // --- orders row range
    cat.map(O_ORDERDATE);
    int64_t hiRow = lower_bound_col(od, NO, d2);            // rows [0,hiRow): o_orderdate < d2
    int64_t loRow = 0, midRow = hiRow;                      // [loRow,midRow): test l_shipdate; [midRow,hiRow): all lineitems qualify
    if (allq) midRow = 0;
    else if (have_spread) {
        loRow = lower_bound_col(od, NO, d3 - shi + 1);      // o_orderdate + shi > d3 is necessary
        midRow = lower_bound_col(od, NO, d3 - slo + 1);     // o_orderdate + slo > d3 is sufficient
    }
    loRow = std::min(loRow, hiRow);
    midRow = std::max(loRow, std::min(midRow, hiRow));
    if (loRow >= hiRow) { PL_FAST("plan.empty_result_shortcut"); emit(all); return; }
    STAGE("rowrange");

    for (int i : {O_CUSTROW, O_LIOFF, O_ORDERKEY, O_SHIPPRIO, L_EP, L_DISC}) cat.map(i);
    if (midRow > loRow) cat.map(L_SHIP);
    S.ocr = (const int32_t*)c[O_CUSTROW].v; S.off = (const int32_t*)c[O_LIOFF].v;
    if (S.off[0] != 0 || S.off[NO] != NL) { PL_REFUSE("format.li_offsets_cover"); fprintf(stderr, "ASSUMPTION VIOLATED: orders.li_offsets does not cover lineitem\n"); _exit(3); }
    S.cship = &c[L_SHIP]; S.cep = &c[L_EP]; S.cdisc = &c[L_DISC]; S.cod = &od; S.cokey = &c[O_ORDERKEY]; S.cprio = &c[O_SHIPPRIO];
    S.ship16 = (const int16_t*)c[L_SHIP].v; S.ep32 = (const int32_t*)c[L_EP].v; S.disc8 = (const int8_t*)c[L_DISC].v;
    // typed kernel: int64 sums must be exact -> bound |ep| * |100 - disc| * (lineitem rows) by the recorded ranges
    S.typed = false;
    if (HAVE_AVX512 && c[L_SHIP].width == 2 && c[L_EP].width == 4 && c[L_DISC].width == 1 &&
        c[L_EP].has_min && c[L_EP].has_max && c[L_DISC].has_min && c[L_DISC].has_max) {
        i128 me = std::max<i128>(c[L_EP].max < 0 ? -(i128)c[L_EP].max : c[L_EP].max, c[L_EP].min < 0 ? -(i128)c[L_EP].min : c[L_EP].min);
        i128 a = 100 - (i128)c[L_DISC].min, b = 100 - (i128)c[L_DISC].max;
        i128 md = std::max<i128>(a < 0 ? -a : a, b < 0 ? -b : b);
        if (me * md * (i128)NL <= (i128)INT64_MAX) S.typed = true;
    }
#ifdef TEST_NO_TYPED
    S.typed = false;
#endif
    { const bool pl_w = HAVE_AVX512 && c[L_SHIP].width == 2 && c[L_EP].width == 4 && c[L_DISC].width == 1;
      PL_DECIDE("col_widths", pl_w);
      if (pl_w) PL_DECIDE("minmax.arith_bound", S.typed); }
    S.loRow = loRow; S.midRow = midRow; S.hiRow = hiRow; S.d3 = d3;

    // --- threads: only as many as the amount of work pays for (starting a thread costs about as much as
    //     scanning 10^4 orders, so the useful number grows with the square root of the range)
    const int64_t work = hiRow - loRow;
    const int64_t morsels = (work + MORSEL - 1) / MORSEL;
    int T = (int)std::llround(TCOEF * std::sqrt(std::sqrt((double)work)));
    T = (int)std::max<int64_t>(1, std::min<int64_t>(std::min<int64_t>(nthreads, (morsels + 1) / 2), T));
    S.morsels = morsels; S.T = T;
    S.taken.store(0, std::memory_order_relaxed); S.done.store(0, std::memory_order_relaxed);
    // never freed: a thread that starts late may look at these after run_fast() has returned (the process
    // exits right after the result is printed)
    Part* parts = new Part[T];
    for (int t = 0; t < T; t++) { parts[t].next.store(morsels * t / T, std::memory_order_relaxed); parts[t].end = morsels * (t + 1) / T; }
    RTop* tops = new RTop[T];
    ThreadArg* args = new ThreadArg[T];
    for (int t = 0; t < T; t++) args[t] = ThreadArg{&S, t};
    S.parts = parts; S.tops = tops; S.args = args; S.stacks = nullptr;
    all.reserve((size_t)T * K);
    if (T > 1) {
        void* st = mmap(nullptr, (size_t)(T - 1) * STACK_BYTES, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE | MAP_STACK, -1, 0);
        if (st != MAP_FAILED) { S.stacks = (char*)st; spawn_children(S, 0); }
    }
    STAGE("spawned");
    worker(S, 0);
    // every morsel was handed out exactly once; wait until all of them are finished (threads that have not
    // started yet find no work, so there is no need to wait for them)
    for (unsigned spin = 0; S.done.load(std::memory_order_acquire) < morsels; spin++) {
        if (spin < 20000) __builtin_ia32_pause(); else sched_yield();
    }
    STAGE("scandone");
    std::vector<REnt> cand;
    cand.reserve((size_t)T * K);
    for (int t = 0; t < T; t++) for (int i = 0; i < tops[t].n; i++) cand.push_back(tops[t].e[i]);
    auto cmp = [&](const REnt& a, const REnt& b) { return better_row(S, a, b); };
    if (cand.size() > (size_t)K) { std::partial_sort(cand.begin(), cand.begin() + K, cand.end(), cmp); cand.resize(K); }
    for (auto& x : cand) all.push_back(Ent{x.rev, od.get(x.row), c[O_ORDERKEY].get(x.row), c[O_SHIPPRIO].get(x.row)});
    emit(all);
}

// ------------------------------------------------------------------------------------------------------------
// General path: plain hash join on the key columns. Uses no loader-created structure and no fact.
// ------------------------------------------------------------------------------------------------------------
static void run_general(Catalog& cat, std::string_view segment, int64_t d2, int64_t d3) {
    PL_GENERAL("plan.general_path");
    for (int i : {C_MKT, C_CUSTKEY, O_ORDERKEY, O_CUSTKEY, O_ORDERDATE, O_SHIPPRIO, L_ORDERKEY, L_EP, L_DISC, L_SHIP}) {
        if (!cat.cols[i].present) die(2, "q03: column %s.%s missing from catalog", cat.cols[i].table, cat.cols[i].name);
        if (i != C_MKT && cat.cols[i].enc != E_INT) die(2, "q03: column %s.%s is not an integer column", cat.cols[i].table, cat.cols[i].name);
        if (i == C_MKT && cat.cols[i].enc == E_INT) die(2, "q03: c_mktsegment is not a string column");
        cat.map(i);
    }
    const Col* c = cat.cols;
    std::vector<Ent> all;
    // customers of the segment: key -> number of rows (1 unless the key is duplicated)
    std::unordered_map<int64_t, int64_t> cust;
    {
        const Col& m = c[C_MKT];
        std::vector<uint8_t> dm;
        if (m.enc == E_DICT) { dm.resize(m.dict_n); for (uint32_t k = 0; k < m.dict_n; k++) dm[k] = m.dict_value(k) == segment; }
        for (int64_t i = 0; i < m.n; i++) {
            bool ok = m.enc == E_DICT ? dm[(size_t)m.get(i)] != 0 : m.str(i) == segment;
            if (ok) cust[c[C_CUSTKEY].get(i)]++;
        }
    }
    if (cust.empty()) { emit(all); return; }
    struct G { int64_t key, date, prio, mult; i128 sum; bool any; };
    std::vector<G> gs;
    for (int64_t r = 0, n = c[O_ORDERKEY].n; r < n; r++) {
        int64_t dt = c[O_ORDERDATE].get(r);
        if (!(dt < d2)) continue;
        auto it = cust.find(c[O_CUSTKEY].get(r));
        if (it == cust.end()) continue;
        gs.push_back(G{c[O_ORDERKEY].get(r), dt, c[O_SHIPPRIO].get(r), it->second, 0, false});
    }
    std::sort(gs.begin(), gs.end(), [](const G& a, const G& b) {
        if (a.key != b.key) return a.key < b.key;
        if (a.date != b.date) return a.date < b.date;
        return a.prio < b.prio;
    });
    std::unordered_map<int64_t, std::pair<size_t, size_t>> idx;     // order key -> [first, last) in gs
    idx.reserve(gs.size() * 2);
    for (size_t i = 0; i < gs.size();) {
        size_t j = i; while (j < gs.size() && gs[j].key == gs[i].key) j++;
        idx.emplace(gs[i].key, std::make_pair(i, j)); i = j;
    }
    for (int64_t r = 0, n = c[L_ORDERKEY].n; r < n; r++) {
        if (!(c[L_SHIP].get(r) > d3)) continue;
        auto it = idx.find(c[L_ORDERKEY].get(r));
        if (it == idx.end()) continue;
        i128 v = (i128)c[L_EP].get(r) * (i128)(100 - c[L_DISC].get(r));
        for (size_t i = it->second.first; i < it->second.second; i++) { gs[i].sum += v * gs[i].mult; gs[i].any = true; }
    }
    for (size_t i = 0; i < gs.size();) {       // merge joined rows with equal (l_orderkey, o_orderdate, o_shippriority)
        size_t j = i; i128 s = 0; bool any = false;
        while (j < gs.size() && gs[j].key == gs[i].key && gs[j].date == gs[i].date && gs[j].prio == gs[i].prio) { s += gs[j].sum; any |= gs[j].any; j++; }
        if (any) all.push_back(Ent{s, gs[i].date, gs[i].key, gs[i].prio});
        i = j;
    }
    emit(all);
}

int main(int argc, char** argv) {
#ifdef TIMING
    T0 = now_us();
#endif
    if (argc != 6) die(2, "usage: %s <store_dir> <num_threads> <segment> <order_date_bound> <ship_date_bound>", argv[0]);
    int nthreads = atoi(argv[2]);
    if (nthreads < 1) nthreads = 1;
    if (nthreads > 1024) nthreads = 1024;
    const std::string_view segment(argv[3]);
    const int64_t d2 = parse_date(argv[4], "$2"), d3 = parse_date(argv[5], "$3");

    Catalog cat;
    cat.load(argv[1]);
    STAGE("catalog");
#ifdef FORCE_GENERAL
    run_general(cat, segment, d2, d3);
#else
    if (fast_path_ok(cat)) run_fast(cat, nthreads, segment, d2, d3);
    else run_general(cat, segment, d2, d3);
#endif
    STAGE("done");
    _exit(0);
}
