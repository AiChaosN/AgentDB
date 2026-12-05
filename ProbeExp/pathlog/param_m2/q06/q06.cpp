// q06 -- parameterized TPC-H Q6 over an AgentDB store (format adb1, see CATALOG.md).
//
//   SELECT sum(l_extendedprice * l_discount) FROM lineitem
//   WHERE l_shipdate >= $1 AND l_shipdate < $2 AND l_discount BETWEEN $3 AND $4 AND l_quantity < $5
//
// usage: ./q06 <store_dir> <num_threads> <date_lo> <date_hi> <disc_lo> <disc_hi> <qty_bound>
//
// The program has its own minimal catalog reader instead of store.h: it needs 4 columns of one table, and opening
// the whole store through store.h (every file mmapped) measured ~500 us for open + exit on the development store,
// more than twice this program's whole run for the default parameters. Format knowledge comes from CATALOG.md
// sections 2 and 7 only.
// Every store property used is read from catalog.txt of the store that is opened:
//   * store format, enc / width / n / sql type / scale of the four columns -> SIMD or generic kernel (exit 3 if the
//     layout is not the documented one)
//   * column min / max (when recorded)        -> empty-result and "predicate is always true" shortcuts
//   * zone map of l_shipdate (when zone=1)     -> block skipping, and blocks that need no date test
// Nothing else is assumed; in particular no row order and no value ranges.
#include <immintrin.h>
#include <pthread.h>
#include <sched.h>

#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <cstring>

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

typedef __int128 i128;
typedef unsigned __int128 u128;
#include "../../pathlog.h"   // [pathlog] instrumentation: PATH lines on stderr

// ------------------------------------------------------------------------------------------------ utilities
static void wr(int fd, const char* s, size_t n) {
    while (n) { ssize_t k = write(fd, s, n); if (k <= 0) break; s += k; n -= (size_t)k; }
}
[[noreturn]] static void fail(int code, const char* a, const char* b = "", const char* c = "") {
    wr(2, a, strlen(a)); wr(2, b, strlen(b)); wr(2, c, strlen(c)); wr(2, "\n", 1);
    _exit(code);
}
[[noreturn]] static void violated(const char* what, const char* more = "") { fail(3, "ASSUMPTION VIOLATED: ", what, more); }
[[noreturn]] static void badparam(const char* which, const char* val) { fail(2, "q06: cannot convert parameter ", which, val); }

static inline bool is_space(char c) { return c == ' ' || (c >= '\t' && c <= '\r'); }
static inline bool is_digit(char c) { return c >= '0' && c <= '9'; }

// ------------------------------------------------------------------------------------------------ parameters
// CAST(<string> AS DATE), DuckDB semantics (non-strict string cast): [ws][-]Y+ sep M[M] sep D[D] [" (BC)"] rest,
// sep one of ' ', '-', '/', '\'; rest must not start with a digit; also [-]infinity and epoch.
static int64_t days_from_civil(int64_t y, unsigned m, unsigned d) {
    y -= m <= 2;
    const int64_t era = (y >= 0 ? y : y - 399) / 400;
    const unsigned yoe = (unsigned)(y - era * 400);
    const unsigned doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
    const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    return era * 146097 + (int64_t)doe - 719468;
}
static bool match_special(const char* s, size_t len, size_t& pos, const char* special) {
    size_t p = pos;
    for (; p < len && *special; ++p) {
        char c = s[p]; if (c >= 'A' && c <= 'Z') c = (char)(c - 'A' + 'a');
        if (c != *special++) return false;
    }
    if (*special) return false;
    pos = p; return true;
}
static bool parse_date(const char* s, int64_t& out) {
    size_t len = strlen(s), pos = 0;
    while (pos < len && is_space(s[pos])) pos++;
    if (pos >= len) return false;
    bool yearneg = false;
    if (s[pos] == '-') { yearneg = true; pos++; if (pos >= len) return false; }
    if (!is_digit(s[pos])) {
        if (match_special(s, len, pos, "infinity")) out = yearneg ? -(int64_t)INT32_MAX : (int64_t)INT32_MAX;
        else if (match_special(s, len, pos, "epoch")) out = 0;
        else return false;
        while (pos < len && is_space(s[pos])) pos++;
        return pos == len;
    }
    int64_t year = 0;
    for (; pos < len && is_digit(s[pos]); pos++) {
        if (year >= 100000000) return false;
        year = year * 10 + (s[pos] - '0');
    }
    if (yearneg) year = -year;
    if (pos >= len) return false;
    char sep = s[pos];
    if (!(sep == ' ' || sep == '-' || sep == '/' || sep == '\\')) return false;
    pos++;
    auto two = [&](int& r) -> bool {
        if (pos < len && is_digit(s[pos])) {
            r = s[pos++] - '0';
            if (pos < len && is_digit(s[pos])) r = r * 10 + (s[pos++] - '0');
            return true;
        }
        return false;
    };
    int month = 0, day = 0;
    if (!two(month)) return false;
    if (pos >= len) return false;
    if (s[pos++] != sep) return false;
    if (pos >= len) return false;
    if (!two(day)) return false;
    if (len - pos >= 5 && is_space(s[pos]) && s[pos + 1] == '(' && s[pos + 2] == 'B' && s[pos + 3] == 'C' && s[pos + 4] == ')') {
        if (yearneg || year == 0) return false;
        year = -year + 1; pos += 5;
    }
    if (pos < len && is_digit(s[pos])) return false;
    if (month < 1 || month > 12 || day < 1) return false;
    static const int mdays[12] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    bool leap = (year % 4 == 0) && (year % 100 != 0 || year % 400 == 0);
    if (day > mdays[month - 1] + (month == 2 && leap ? 1 : 0)) return false;
    out = days_from_civil(year, (unsigned)month, (unsigned)day);
    if (out <= -(int64_t)INT32_MAX || out >= (int64_t)INT32_MAX) return false;   // outside DuckDB's DATE range
    return true;
}

// CAST(<string> AS DECIMAL(15,2)) -> exact hundredths, DuckDB semantics: [ws][+-]digits[.digits][e[+-]digits][ws],
// '_' allowed between digits, the third fractional digit rounds half away from zero, more than 13 integer digits fail.
struct DecState {
    int64_t result = 0; int digit_count = 0, decimal_count = 0, excessive = 0;
    int exp_type = 0;   // 0 none, 1 positive, 2 negative
    bool round_set = false, should_round = false, neg = false;
};
static const int DEC_WIDTH = 15, DEC_SCALE = 2, DEC_MAXW = 18;
static const int64_t DEC_LIMIT = 1000000000000000LL;   // 10^15
static bool dec_digit(DecState& st, int digit) {
    if (st.result == 0 && digit == 0) return true;
    if (st.digit_count == DEC_WIDTH - DEC_SCALE) return false;
    st.digit_count++;
    st.result = st.neg ? st.result * 10 - digit : st.result * 10 + digit;
    return true;
}
static bool dec_decimal(DecState& st, int digit) {
    if (st.decimal_count == DEC_SCALE && !st.round_set) { st.round_set = true; st.should_round = digit >= 5; }
    if (st.decimal_count + st.digit_count >= DEC_MAXW) return true;
    st.decimal_count++;
    st.result = st.neg ? st.result * 10 - digit : st.result * 10 + digit;
    return true;
}
static void dec_roundup(DecState& st) { st.result += st.neg ? -1 : 1; }
static bool dec_finalize(DecState& st) {
    if (st.exp_type != 1 && st.decimal_count > DEC_SCALE) st.excessive = st.decimal_count - DEC_SCALE;
    if (st.excessive) {
        bool round_up = false;
        for (int i = 0; i < st.excessive; i++) {
            int64_t mod = st.result % 10;
            round_up = st.neg ? mod <= -5 : mod >= 5;
            st.result /= 10;
        }
        if (st.exp_type == 1 && round_up) dec_roundup(st);
        st.decimal_count = DEC_SCALE;
    }
    if (st.exp_type == 0 && st.round_set && st.should_round) dec_roundup(st);
    for (int i = st.decimal_count; i < DEC_SCALE; i++) st.result *= 10;
    return st.neg ? st.result > -DEC_LIMIT : st.result < DEC_LIMIT;
}
static bool dec_exponent(DecState& st, int64_t exponent) {
    int64_t decimal_excess = st.decimal_count > DEC_SCALE ? st.decimal_count - DEC_SCALE : 0;
    if (exponent > 0) {
        st.exp_type = 1;
        if (decimal_excess > exponent) { st.excessive = (int)(decimal_excess - exponent); exponent = 0; }
        else exponent -= decimal_excess;
    } else if (exponent < 0) st.exp_type = 2;
    if (!dec_finalize(st)) return false;
    if (exponent < 0) {
        bool round_up = false;
        for (int64_t i = 0; i < -exponent; i++) {
            int64_t mod = st.result % 10;
            round_up = st.neg ? mod <= -5 : mod >= 5;
            st.result /= 10;
            if (st.result == 0) break;
        }
        if (round_up) dec_roundup(st);
        return true;
    }
    for (int64_t i = 0; i < exponent; i++) {
        if (st.result == 0) break;               // appending zeros to 0 changes nothing
        if (!dec_digit(st, 0)) return false;
    }
    return true;
}
// exponent: [+-]digits[ws]   (DuckDB rejects a fraction in the exponent)
static bool parse_exponent(const char* s, size_t len, int64_t& out) {
    size_t pos = 0; bool neg = false;
    if (len == 0) return false;
    if (s[0] == '-') { neg = true; pos = 1; } else if (s[0] == '+') pos = 1;
    size_t start = pos; int64_t v = 0;
    while (pos < len) {
        if (!is_digit(s[pos])) {
            if (is_space(s[pos])) { while (++pos < len) if (!is_space(s[pos])) return false; break; }
            return false;
        }
        v = v * 10 + (s[pos++] - '0');
        if (v > 32767) return false;             // exponent is a 16-bit integer in DuckDB
        if (pos != len && s[pos] == '_') { pos++; if (pos == len || !is_digit(s[pos])) return false; }
    }
    if (pos <= start) return false;
    out = neg ? -v : v; return true;
}
static bool parse_decimal(const char* s, int64_t& out) {
    size_t len = strlen(s);
    while (len > 0 && is_space(*s)) { s++; len--; }
    if (len == 0) return false;
    DecState st;
    size_t start = 0;
    if (s[0] == '-') { st.neg = true; start = 1; }
    else if (s[0] == '+') start = 1;
    else if (len > 1 && s[0] == '0' && (s[1] == 'x' || s[1] == 'X' || s[1] == 'b' || s[1] == 'B')) return false;
    size_t pos = start;
    while (pos < len) {
        if (!is_digit(s[pos])) {
            if (s[pos] == '.') {
                bool before = pos > start; pos++; size_t sd = pos;
                while (pos < len && is_digit(s[pos])) {
                    dec_decimal(st, s[pos] - '0'); pos++;
                    if (pos != len && s[pos] == '_') { pos++; if (pos == len || !is_digit(s[pos])) return false; }
                }
                if (!(before || pos > sd)) return false;
                if (pos >= len) break;
            }
            if (is_space(s[pos])) { while (++pos < len) if (!is_space(s[pos])) return false; break; }
            if (s[pos] == 'e' || s[pos] == 'E') {
                if (pos == start) return false;
                pos++; if (pos >= len) return false;
                int64_t ex = 0;
                if (!parse_exponent(s + pos, len - pos, ex)) return false;
                if (!dec_exponent(st, ex)) return false;
                out = st.result; return true;
            }
            return false;
        }
        if (!dec_digit(st, s[pos++] - '0')) return false;
        if (pos != len && s[pos] == '_') { pos++; if (pos == len || !is_digit(s[pos])) return false; }
    }
    if (!dec_finalize(st)) return false;
    if (pos <= start) return false;
    out = st.result; return true;
}

// ------------------------------------------------------------------------------------------------ catalog
struct Col {
    const char* name; const char* sql_want;
    bool found = false, enc_int = false, sql_ok = false, scale2 = false, zone = false, has_min = false, has_max = false;
    int width = 0; int64_t n = -1, min = 0, max = 0;
    Col(const char* nm, const char* sq) : name(nm), sql_want(sq) {}
};
static bool tok(const char*& p, const char* e, const char*& ts, size_t& tl) {
    while (p < e && (*p == ' ' || *p == '\t' || *p == '\r')) p++;
    if (p >= e) return false;
    ts = p;
    while (p < e && *p != ' ' && *p != '\t' && *p != '\r') p++;
    tl = (size_t)(p - ts); return true;
}
static inline bool eq(const char* ts, size_t tl, const char* lit) { size_t n = strlen(lit); return tl == n && memcmp(ts, lit, n) == 0; }
static bool to_i64(const char* s, size_t n, int64_t& out) {
    if (n == 0) return false;
    size_t i = 0; bool neg = false;
    if (s[0] == '-') { neg = true; i = 1; if (n == 1) return false; }
    uint64_t v = 0;
    for (; i < n; i++) { if (!is_digit(s[i])) return false; v = v * 10 + (uint64_t)(s[i] - '0'); }
    out = neg ? -(int64_t)v : (int64_t)v; return true;
}
// key=value token: returns true and the value if the key matches
static inline bool kv(const char* ts, size_t tl, const char* key, const char*& vs, size_t& vl) {
    size_t k = strlen(key);
    if (tl <= k || ts[k] != '=' || memcmp(ts, key, k) != 0) return false;
    vs = ts + k + 1; vl = tl - k - 1; return true;
}

static size_t g_dirlen; static char g_path[4200];
static int open_rel(const char* a, const char* b, const char* c) {
    size_t la = strlen(a), lb = strlen(b), lc = strlen(c);
    if (g_dirlen + 1 + la + lb + lc + 1 > sizeof g_path) fail(2, "q06: path too long");
    char* p = g_path + g_dirlen; *p++ = '/';
    memcpy(p, a, la); p += la; memcpy(p, b, lb); p += lb; memcpy(p, c, lc); p += lc; *p = 0;
    int fd = open(g_path, O_RDONLY | O_CLOEXEC);
    if (fd < 0) fail(2, "q06: cannot open ", g_path);
    return fd;
}
static const void* map_col(Col& c) {
    size_t bytes = (size_t)c.n * (size_t)c.width;
    int fd = open_rel("lineitem/", c.name, ".v");
    struct stat sb;
    if (fstat(fd, &sb) != 0 || (size_t)sb.st_size != bytes) PL_REFUSE("format.value_file_size"), violated("value file size differs from n*width: ", g_path);
    if (bytes == 0) return nullptr;
    void* p = mmap(nullptr, bytes, PROT_READ, MAP_SHARED, fd, 0);
    if (p == MAP_FAILED) fail(2, "q06: mmap failed: ", g_path);
    close(fd);
    return p;
}

// ------------------------------------------------------------------------------------------------ query state
struct alignas(64) Res { i128 sum = 0; int64_t cnt = 0; };
struct Ptrs { const void *ship, *disc, *qty, *ep; };
static struct {
    Ptrs shared;
    int wship, wdisc, wqty, wep;
    int64_t rows, block;
    // original predicate (hundredths / days), used by the generic kernel
    int64_t A, B, dlo, dhi, Q;
    // clamped predicate, guaranteed inside the value range of the narrow column types (SIMD kernel)
    int64_t cA, cB, cdlo, cdhi;
    bool use_qty, use_disc, fast;
    const uint64_t* tasks; int64_t ntasks;     // task = block << 1 | needs_date_test
} G;

// SIMD kernel for the narrow layout: l_shipdate int16, l_discount int8, l_quantity int16, l_extendedprice int32.
// |ep*disc| < 2^38 per row; a lane of an accumulator receives n/16 products, n <= 2^20 per call -> no overflow.
template <bool DATE, bool QTY, bool DISC>
static void kern(const int16_t* ship, const int8_t* disc, const int16_t* qty, const int32_t* ep, int64_t n, Res& r) {
    const __m128i vdlo = _mm_set1_epi8((char)G.cdlo), vdr = _mm_set1_epi8((char)(G.cdhi - G.cdlo));
    const __m256i vq = _mm256_set1_epi16((short)G.Q);
    const __m256i vA = _mm256_set1_epi16((short)G.cA), vr = _mm256_set1_epi16((short)(G.cB - 1 - G.cA));
    __m512i acc0 = _mm512_setzero_si512(), acc1 = _mm512_setzero_si512();
    __mmask16 any = 0;
    int64_t i = 0;
    for (; i + 16 <= n; i += 16) {
        __m128i d = _mm_loadu_si128((const __m128i*)(disc + i));
        __mmask16 m = 0xFFFF;
        if (DISC) m = _mm_cmple_epu8_mask(_mm_sub_epi8(d, vdlo), vdr);
        if (QTY) m = _mm256_mask_cmplt_epi16_mask(m, _mm256_loadu_si256((const __m256i*)(qty + i)), vq);
        if (DATE) m = _mm256_mask_cmple_epu16_mask(m, _mm256_sub_epi16(_mm256_loadu_si256((const __m256i*)(ship + i)), vA), vr);
        __m512i e = _mm512_maskz_loadu_epi32(m, ep + i);
        __m512i dd = _mm512_cvtepi8_epi32(d);
        acc0 = _mm512_add_epi64(acc0, _mm512_mul_epi32(e, dd));
        acc1 = _mm512_add_epi64(acc1, _mm512_mul_epi32(_mm512_srli_epi64(e, 32), _mm512_srli_epi64(dd, 32)));
        any = (__mmask16)(any | m);
    }
    if (i < n) {
        const __mmask16 tm = (__mmask16)((1u << (n - i)) - 1);
        __m128i d = _mm_maskz_loadu_epi8(tm, disc + i);
        __mmask16 m = tm;
        if (DISC) m = _mm_mask_cmple_epu8_mask(m, _mm_sub_epi8(d, vdlo), vdr);
        if (QTY) m = _mm256_mask_cmplt_epi16_mask(m, _mm256_maskz_loadu_epi16(tm, qty + i), vq);
        if (DATE) m = _mm256_mask_cmple_epu16_mask(m, _mm256_sub_epi16(_mm256_maskz_loadu_epi16(tm, ship + i), vA), vr);
        __m512i e = _mm512_maskz_loadu_epi32(m, ep + i);
        __m512i dd = _mm512_cvtepi8_epi32(d);
        acc0 = _mm512_add_epi64(acc0, _mm512_mul_epi32(e, dd));
        acc1 = _mm512_add_epi64(acc1, _mm512_mul_epi32(_mm512_srli_epi64(e, 32), _mm512_srli_epi64(dd, 32)));
        any = (__mmask16)(any | m);
    }
    r.sum += (i128)_mm512_reduce_add_epi64(acc0) + (i128)_mm512_reduce_add_epi64(acc1);
    r.cnt += any != 0;
}

static void decode(const void* v, int width, int64_t begin, int64_t n, int64_t* out) {
    switch (width) {
        case 1: { auto s = (const int8_t*)v + begin; for (int64_t i = 0; i < n; i++) out[i] = s[i]; return; }
        case 2: { auto s = (const int16_t*)v + begin; for (int64_t i = 0; i < n; i++) out[i] = s[i]; return; }
        case 4: { auto s = (const int32_t*)v + begin; for (int64_t i = 0; i < n; i++) out[i] = s[i]; return; }
        default: { auto s = (const int64_t*)v + begin; for (int64_t i = 0; i < n; i++) out[i] = s[i]; return; }
    }
}
// Generic kernel: any column widths, exact 128-bit arithmetic.
static void generic(const Ptrs& P, int64_t row0, int64_t n, bool need_date, Res& r, int64_t* buf) {
    const int64_t CH = 4096;
    int64_t *bs = buf, *bd = buf + CH, *bq = buf + 2 * CH, *be = buf + 3 * CH;
    i128 sum = 0; int64_t cnt = 0;
    for (int64_t o = 0; o < n; o += CH) {
        int64_t k = n - o < CH ? n - o : CH;
        decode(P.disc, G.wdisc, row0 + o, k, bd);
        decode(P.ep, G.wep, row0 + o, k, be);
        if (G.use_qty) decode(P.qty, G.wqty, row0 + o, k, bq);
        if (need_date) decode(P.ship, G.wship, row0 + o, k, bs);
        for (int64_t i = 0; i < k; i++) {
            bool ok = bd[i] >= G.dlo && bd[i] <= G.dhi;
            if (G.use_qty) ok = ok && bq[i] < G.Q;
            if (need_date) ok = ok && bs[i] >= G.A && bs[i] < G.B;
            if (ok) { sum += (i128)be[i] * (i128)bd[i]; cnt++; }
        }
    }
    r.sum += sum; r.cnt += cnt;
}

// Scheduling: the block list is cut into one contiguous range per thread. A thread scans its own range front to
// back and then steals single blocks from the back of the other ranges. Contiguous private ranges matter because
// the first touch of the mapped files is the dominant cost: threads that fault neighbouring pages serialise on the
// same page-table lock / page-cache folio.
struct alignas(64) Range { std::atomic<uint64_t> st; };      // lo (low 32 bits) | hi << 32, task indices
static Range* g_rng; static int g_T;
static inline int64_t pop_front(Range& g) {
    uint64_t s = g.st.load(std::memory_order_relaxed);
    for (;;) {
        const uint32_t lo = (uint32_t)s, hi = (uint32_t)(s >> 32);
        if (lo >= hi) return -1;
        if (g.st.compare_exchange_weak(s, (s & 0xFFFFFFFF00000000ull) | (uint64_t)(lo + 1), std::memory_order_relaxed)) return lo;
    }
}
static inline int64_t pop_back(Range& g) {
    uint64_t s = g.st.load(std::memory_order_relaxed);
    for (;;) {
        const uint32_t lo = (uint32_t)s, hi = (uint32_t)(s >> 32);
        if (lo >= hi) return -1;
        if (g.st.compare_exchange_weak(s, ((uint64_t)(hi - 1) << 32) | lo, std::memory_order_relaxed)) return hi - 1;
    }
}
static inline bool range_empty(Range& g) {
    const uint64_t s = g.st.load(std::memory_order_relaxed);
    return (uint32_t)s >= (uint32_t)(s >> 32);
}

static inline void do_task(const Ptrs& P, int64_t t, Res& r, int64_t*& buf) {
    const uint64_t tk = G.tasks[t];
    const int64_t row0 = (int64_t)(tk >> 1) * G.block;
    const bool nd = tk & 1;
    const int64_t n = G.rows - row0 < G.block ? G.rows - row0 : G.block;
    if (G.fast) {
        const int16_t* ship = (const int16_t*)P.ship; const int8_t* disc = (const int8_t*)P.disc;
        const int16_t* qty = (const int16_t*)P.qty; const int32_t* ep = (const int32_t*)P.ep;
        const int variant = (G.use_qty ? 2 : 0) | (G.use_disc ? 1 : 0) | (nd ? 4 : 0);
        for (int64_t o = 0; o < n; o += (1 << 20)) {
            const int64_t k = n - o < (1 << 20) ? n - o : (1 << 20);
            const int64_t b = row0 + o;
            switch (variant) {
                case 0: kern<false, false, false>(ship, disc + b, qty, ep + b, k, r); break;
                case 1: kern<false, false, true>(ship, disc + b, qty, ep + b, k, r); break;
                case 2: kern<false, true, false>(ship, disc + b, qty + b, ep + b, k, r); break;
                case 3: kern<false, true, true>(ship, disc + b, qty + b, ep + b, k, r); break;
                case 4: kern<true, false, false>(ship + b, disc + b, qty, ep + b, k, r); break;
                case 5: kern<true, false, true>(ship + b, disc + b, qty, ep + b, k, r); break;
                case 6: kern<true, true, false>(ship + b, disc + b, qty + b, ep + b, k, r); break;
                default: kern<true, true, true>(ship + b, disc + b, qty + b, ep + b, k, r); break;
            }
        }
    } else {
        if (!buf) { buf = (int64_t*)malloc(4 * 4096 * sizeof(int64_t)); if (!buf) fail(2, "q06: out of memory"); }
        generic(P, row0, n, nd, r, buf);
    }
}
static void work(int id, Res& r) {
    int64_t* buf = nullptr; int64_t t;
    const Ptrs P = G.shared;
    while ((t = pop_front(g_rng[id])) >= 0) do_task(P, t, r, buf);
    for (int k = 1; k < g_T; k++) {
        Range& v = g_rng[(id + k) % g_T];
        while ((t = pop_back(v)) >= 0) do_task(P, t, r, buf);
    }
    free(buf);
}

[[noreturn]] static void emit_null() { wr(1, "NULL\n", 5); _exit(0); }

// Threads are started as a binomial tree (every thread starts half of its remaining span, then scans, then joins
// its children), so that reaching T threads takes log2(T) thread creations of wall time instead of T.
//
// How many threads: the scan of one 16384-row block costs a few microseconds (most of it first-touch page faults),
// starting a thread ~15 us, and concurrent faults on one mapping scale poorly, so the count grows slowly with the
// number of blocks. The constants are measured on the development machine (see REPORT.md):
//   < 16 blocks: one thread per 8 blocks;  otherwise 6 threads, plus one per 64 blocks beyond 48,
//   never more than num_threads, and never more than one per physical core (memory-bound scan).
static int physical_core_cap(int want) {
    cpu_set_t set; int ncpu = 0;
    if (sched_getaffinity(0, sizeof set, &set) == 0) ncpu = CPU_COUNT(&set);
    if (ncpu <= 0) return want;
    char c = '0';
    int fd = open("/sys/devices/system/cpu/smt/active", O_RDONLY | O_CLOEXEC);
    if (fd >= 0) { if (read(fd, &c, 1) != 1) c = '0'; close(fd); }
    int cap = c == '1' ? ncpu / 2 : ncpu;
    if (cap < 6) cap = 6;
    return want < cap ? want : cap;
}
static int choose_threads(int64_t ntasks, int nthreads) {
    int64_t want = ntasks < 16 ? ntasks / 8 : 6 + (ntasks > 48 ? (ntasks - 48) / 64 : 0);
    if (want > nthreads) want = nthreads;
    if (want < 1) want = 1;
    if (want > 8) want = physical_core_cap((int)want);
    return (int)want;
}
static Res* g_res; static pthread_t* g_th; static pthread_attr_t g_at;
static void* thread_main(void* p);
static void run_span(int id, int span) {
    int kids[40]; int nk = 0;
    while (span > 1) {
        const int half = span / 2, cid = id + span - half;
        if (range_empty(g_rng[cid])) break;                       // its share is already done: the scan is nearly over
        const uintptr_t arg = (uintptr_t)(uint32_t)cid | ((uintptr_t)(uint32_t)half << 32);
        if (pthread_create(&g_th[cid], &g_at, thread_main, (void*)arg) != 0) break;
        kids[nk++] = cid; span -= half;
    }
    work(id, g_res[id]);
    for (int i = 0; i < nk; i++) pthread_join(g_th[kids[i]], nullptr);
}
static void* thread_main(void* p) {
    const uintptr_t a = (uintptr_t)p;
    run_span((int)(uint32_t)a, (int)(uint32_t)(a >> 32));
    return nullptr;
}


int main(int argc, char** argv) {
    if (argc != 8) fail(2, "usage: q06 <store_dir> <num_threads> <date_lo> <date_hi> <disc_lo> <disc_hi> <qty_bound>");
    int nthreads = atoi(argv[2]); if (nthreads < 1) nthreads = 1;
    int64_t A, B, dlo, dhi, Q;
    if (!parse_date(argv[3], A)) badparam("$1 to DATE: ", argv[3]);
    if (!parse_date(argv[4], B)) badparam("$2 to DATE: ", argv[4]);
    if (!parse_decimal(argv[5], dlo)) badparam("$3 to DECIMAL(15,2): ", argv[5]);
    if (!parse_decimal(argv[6], dhi)) badparam("$4 to DECIMAL(15,2): ", argv[6]);
    if (!parse_decimal(argv[7], Q)) badparam("$5 to DECIMAL(15,2): ", argv[7]);

    // ---- catalog ----
    g_dirlen = strlen(argv[1]);
    if (g_dirlen + 64 > sizeof g_path) fail(2, "q06: store path too long");
    memcpy(g_path, argv[1], g_dirlen);
    int cfd = open_rel("catalog.txt", "", "");
    struct stat sb;
    if (fstat(cfd, &sb) != 0) fail(2, "q06: cannot stat catalog.txt");
    size_t clen = (size_t)sb.st_size;
    char* cat = (char*)malloc(clen + 1);
    if (!cat) fail(2, "q06: out of memory");
    { size_t got = 0; while (got < clen) { ssize_t k = read(cfd, cat + got, clen - got); if (k <= 0) break; got += (size_t)k; } clen = got; }
    close(cfd);

    Col ship("l_shipdate", "DATE"), disc("l_discount", "DECIMAL"), qty("l_quantity", "DECIMAL"), ep("l_extendedprice", "DECIMAL");
    Col* cols[4] = {&ship, &disc, &qty, &ep};
    bool fmt_ok = false, have_table = false; int64_t rows = -1, block = -1, store_block = -1;
    for (const char *p = cat, *end = cat + clen; p < end;) {
        const char* eol = (const char*)memchr(p, '\n', (size_t)(end - p)); if (!eol) eol = end;
        const char* q = p; p = eol + 1;
        const char *ts, *vs; size_t tl, vl;
        if (!tok(q, eol, ts, tl)) continue;
        if (eq(ts, tl, "col")) {
            if (!tok(q, eol, ts, tl) || !eq(ts, tl, "lineitem")) continue;
            if (!tok(q, eol, ts, tl)) continue;
            Col* c = nullptr;
            for (Col* x : cols) if (eq(ts, tl, x->name)) c = x;
            if (!c) continue;
            c->found = true;
            while (tok(q, eol, ts, tl)) {
                int64_t iv;
                if (kv(ts, tl, "sql", vs, vl)) c->sql_ok = eq(vs, vl, c->sql_want);
                else if (kv(ts, tl, "enc", vs, vl)) c->enc_int = eq(vs, vl, "int");
                else if (kv(ts, tl, "width", vs, vl)) { if (to_i64(vs, vl, iv)) c->width = (int)iv; }
                else if (kv(ts, tl, "n", vs, vl)) { if (to_i64(vs, vl, iv)) c->n = iv; }
                else if (kv(ts, tl, "min", vs, vl)) { if (to_i64(vs, vl, iv)) { c->min = iv; c->has_min = true; } }
                else if (kv(ts, tl, "max", vs, vl)) { if (to_i64(vs, vl, iv)) { c->max = iv; c->has_max = true; } }
                else if (kv(ts, tl, "zone", vs, vl)) c->zone = eq(vs, vl, "1");
                else if (kv(ts, tl, "scale", vs, vl)) c->scale2 = eq(vs, vl, "2");
            }
        } else if (eq(ts, tl, "table")) {
            if (!tok(q, eol, ts, tl) || !eq(ts, tl, "lineitem")) continue;
            have_table = true;
            while (tok(q, eol, ts, tl)) {
                int64_t iv;
                if (kv(ts, tl, "rows", vs, vl)) { if (to_i64(vs, vl, iv)) rows = iv; }
                else if (kv(ts, tl, "block", vs, vl)) { if (to_i64(vs, vl, iv)) block = iv; }
            }
        } else if (eq(ts, tl, "store")) {
            while (tok(q, eol, ts, tl)) {
                int64_t iv;
                if (kv(ts, tl, "format", vs, vl)) fmt_ok = eq(vs, vl, "adb1");
                else if (kv(ts, tl, "block_rows", vs, vl)) { if (to_i64(vs, vl, iv)) store_block = iv; }
            }
        }
    }
    if (!fmt_ok) PL_REFUSE("format.store_adb1"), violated("catalog.txt: store format is not adb1");
    if (!have_table || rows < 0) PL_REFUSE("format.table_line"), violated("catalog.txt: table lineitem / rows not found");
    if (block <= 0) block = store_block;
    if (block <= 0) PL_REFUSE("format.block_rows"), violated("catalog.txt: block size of lineitem not found");
    for (Col* c : cols) {
        if (!c->found) PL_REFUSE("format.column_missing"), violated("catalog.txt: column not found: lineitem.", c->name);
        if (!c->sql_ok) PL_REFUSE("format.sql_type"), violated("unexpected SQL type of lineitem.", c->name);
        if (!c->enc_int) PL_REFUSE("format.numeric_enc_int"), violated("column is not enc=int: lineitem.", c->name);
        if (c->width != 1 && c->width != 2 && c->width != 4 && c->width != 8) PL_REFUSE("format.numeric_enc_int"), violated("unsupported width of lineitem.", c->name);
        if (c->n != rows) PL_REFUSE("format.column_rows"), violated("column length differs from table rows: lineitem.", c->name);
        if (c != &ship && !c->scale2) PL_REFUSE("format.sql_type"), violated("DECIMAL column without scale=2: lineitem.", c->name);
    }
    if (rows == 0) emit_null();

    // ---- value bounds per column: type range, narrowed by the recorded min/max facts ----
    auto lo_of = [](const Col& c) { int64_t t = c.width == 8 ? INT64_MIN : -((int64_t)1 << (8 * c.width - 1)); return c.has_min && c.min > t ? c.min : t; };
    auto hi_of = [](const Col& c) { int64_t t = c.width == 8 ? INT64_MAX : ((int64_t)1 << (8 * c.width - 1)) - 1; return c.has_max && c.max < t ? c.max : t; };
    const int64_t smin = lo_of(ship), smax = hi_of(ship), dmin = lo_of(disc), dmax = hi_of(disc), qmin = lo_of(qty), qmax = hi_of(qty);

    PL_DECIDE("minmax.l_shipdate", ship.has_min && ship.has_max);
    PL_DECIDE("minmax.l_discount", disc.has_min && disc.has_max);
    PL_DECIDE("minmax.l_quantity", qty.has_min && qty.has_max);
    if (A >= B || dlo > dhi) { PL_FAST("plan.empty_result_shortcut"); emit_null(); }
    if (A > smax || B <= smin) { PL_FAST("plan.empty_result_shortcut"); emit_null(); }
    if (dlo > dmax || dhi < dmin) { PL_FAST("plan.empty_result_shortcut"); emit_null(); }
    if (Q <= qmin) { PL_FAST("plan.empty_result_shortcut"); emit_null(); }
    G.A = A; G.B = B; G.dlo = dlo; G.dhi = dhi; G.Q = Q;
    G.cA = A > smin ? A : smin;
    G.cB = (smax < INT64_MAX && B > smax + 1) ? smax + 1 : B;
    G.cdlo = dlo > dmin ? dlo : dmin; G.cdhi = dhi < dmax ? dhi : dmax;
    G.use_disc = !(dlo <= dmin && dhi >= dmax);
    G.use_qty = !(Q > qmax);
    const bool date_all = A <= smin && B > smax;
    G.rows = rows; G.block = block;

    // ---- block list (zone map of l_shipdate) ----
    const int64_t nblocks = (rows + block - 1) / block;
    if (nblocks >= ((int64_t)1 << 31)) PL_REFUSE("format.too_many_blocks"), violated("more than 2^31 blocks in lineitem");
    uint64_t* tasks = (uint64_t*)malloc((size_t)nblocks * sizeof(uint64_t));
    if (!tasks) fail(2, "q06: out of memory");
    int64_t ntasks = 0; bool any_date = false;
    if (date_all) {
        for (int64_t b = 0; b < nblocks; b++) tasks[ntasks++] = (uint64_t)b << 1;
    } else if (ship.zone) {
        PL_FAST("zone.l_shipdate");
        size_t zbytes = (size_t)nblocks * 16;
        int64_t* z = (int64_t*)malloc(zbytes);
        if (!z) fail(2, "q06: out of memory");
        int zfd = open_rel("lineitem/", ship.name, ".z");
        if (fstat(zfd, &sb) != 0 || (size_t)sb.st_size != zbytes) PL_REFUSE("format.zone_size"), violated("zone map size differs from nblocks*16: ", g_path);
        { size_t got = 0; while (got < zbytes) { ssize_t k = pread(zfd, (char*)z + got, zbytes - got, (off_t)got); if (k <= 0) break; got += (size_t)k; }
          if (got != zbytes) fail(2, "q06: cannot read ", g_path); }
        close(zfd);
        for (int64_t b = 0; b < nblocks; b++) {
            const int64_t zmin = z[2 * b], zmax = z[2 * b + 1];
            if (zmax < A || zmin >= B) continue;
            const bool full = zmin >= A && zmax < B;
            any_date |= !full;
            tasks[ntasks++] = ((uint64_t)b << 1) | (full ? 0 : 1);
        }
        free(z);
    } else {
        PL_GENERAL("zone.l_shipdate");
        any_date = true;
        for (int64_t b = 0; b < nblocks; b++) tasks[ntasks++] = ((uint64_t)b << 1) | 1;
    }
    if (ntasks == 0) { PL_FAST("plan.empty_result_shortcut"); emit_null(); }

    // ---- map only what the scan touches ----
    G.shared.disc = map_col(disc); G.wdisc = disc.width;
    G.shared.ep = map_col(ep); G.wep = ep.width;
    G.shared.qty = G.use_qty ? map_col(qty) : nullptr; G.wqty = qty.width;
    G.shared.ship = any_date ? map_col(ship) : nullptr; G.wship = ship.width;
    G.fast = disc.width == 1 && ep.width == 4 && (!G.use_qty || qty.width == 2) && (!any_date || ship.width == 2);
    PL_DECIDE("col_widths", G.fast);
    G.tasks = tasks; G.ntasks = ntasks;

    // ---- run ----
    const int T = choose_threads(ntasks, nthreads);
    g_T = T;
    g_res = (Res*)aligned_alloc(64, sizeof(Res) * (size_t)T);
    g_rng = (Range*)aligned_alloc(64, sizeof(Range) * (size_t)T);
    g_th = (pthread_t*)malloc(sizeof(pthread_t) * (size_t)T);
    if (!g_res || !g_th || !g_rng) fail(2, "q06: out of memory");
    for (int i = 0; i < T; i++) {
        g_res[i].sum = 0; g_res[i].cnt = 0;
        const uint64_t lo = (uint64_t)(ntasks * i / T), hi = (uint64_t)(ntasks * (i + 1) / T);
        g_rng[i].st.store(lo | (hi << 32), std::memory_order_relaxed);
    }
    if (T > 1) { pthread_attr_init(&g_at); pthread_attr_setstacksize(&g_at, 256 * 1024); pthread_attr_setguardsize(&g_at, 0); }
    run_span(0, T);
    i128 sum = 0; int64_t cnt = 0;
    for (int i = 0; i < T; i++) { sum += g_res[i].sum; cnt += g_res[i].cnt; }
    if (cnt == 0) emit_null();

    // ---- print DECIMAL(38,4): the sum is in units of 1/10000 ----
    char out[64]; int pos = 64;
    out[--pos] = '\n';
    const bool neg = sum < 0;
    u128 u = neg ? (u128)0 - (u128)sum : (u128)sum;
    unsigned frac = (unsigned)(u % 10000); u /= 10000;
    for (int i = 0; i < 4; i++) { out[--pos] = (char)('0' + frac % 10); frac /= 10; }
    out[--pos] = '.';
    do { out[--pos] = (char)('0' + (unsigned)(u % 10)); u /= 10; } while (u != 0);
    if (neg) out[--pos] = '-';
    wr(1, out + pos, (size_t)(64 - pos));
    _exit(0);
}
