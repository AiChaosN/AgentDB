// AgentDB P1 query program for template t-066b3b (TPC-H Q12-style, parameterised).
#include "store.h"   // copy of published/store.h (Column, Enc, date helpers); the store is opened below
#include <atomic>
#include <thread>
#include <string>
#include <vector>
#include <cstdio>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#include <pthread.h>
#include <cstring>
#include <climits>
#include <algorithm>
#include <immintrin.h>

static void violated(const char* what) {
    std::fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    std::exit(3);
}

// Parse a DATE literal "Y-M-D" (DuckDB CAST): year digits, month 1..12, day valid for month.
static bool parse_date(const char* s, int64_t& out) {
    std::string t(s);
    while (!t.empty() && (t.back() == ' ')) t.pop_back();
    size_t p = 0; while (p < t.size() && t[p] == ' ') p++;
    long y = 0, m = 0, d = 0; int ny = 0, nm = 0, nd = 0;
    while (p < t.size() && isdigit((unsigned char)t[p])) { y = y * 10 + (t[p] - '0'); p++; if (++ny > 6) return false; }
    if (p >= t.size() || t[p] != '-' || ny == 0) return false; p++;
    while (p < t.size() && isdigit((unsigned char)t[p])) { m = m * 10 + (t[p] - '0'); p++; if (++nm > 2) return false; }
    if (p >= t.size() || t[p] != '-' || nm == 0) return false; p++;
    while (p < t.size() && isdigit((unsigned char)t[p])) { d = d * 10 + (t[p] - '0'); p++; if (++nd > 2) return false; }
    if (p != t.size() || nd == 0) return false;
    if (m < 1 || m > 12 || d < 1) return false;
    static const int md[12] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    bool leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    int lim = md[m - 1] + (m == 2 && leap ? 1 : 0);
    if (d > lim) return false;
    out = adb::days_from_civil((int)y, (unsigned)m, (unsigned)d);
    return true;
}

struct Counts { int64_t c[3][2]; };

// ---- Thread start-up: binomial-tree spawn on preallocated stacks ----------------------------------------------
// std::thread costs ~12 us per thread here (stack mmap + guard mprotect, serial in main). Threads get static
// (bss) stacks and are spawned as a binomial tree: thread i starts i + 2^k for every 2^k > i, so 32 threads are
// running after ~5 spawn rounds instead of 31 serial spawns. Completion = atomic counter (release/acquire).
static constexpr int kMaxThreads = 64;
static constexpr size_t kStack = 1 << 16;
alignas(4096) static char g_stacks[kMaxThreads][kStack];
static int g_n = 1;
static void (*g_fn)(void*, int) = nullptr;
static void* g_ctx = nullptr;
static std::atomic<int> g_done{0};
static void run_node(int id);
static void* thread_entry(void* a) { run_node((int)(intptr_t)a); return nullptr; }
static void run_node(int id) {
    for (int k = 1; k < g_n; k <<= 1) {
        if (k <= id || id + k >= g_n) continue;
        pthread_attr_t at; pthread_attr_init(&at);
        pthread_attr_setstack(&at, g_stacks[id + k], kStack);
        pthread_attr_setdetachstate(&at, PTHREAD_CREATE_DETACHED);
        pthread_t p;
        bool ok = pthread_create(&p, &at, thread_entry, (void*)(intptr_t)(id + k)) == 0;
        pthread_attr_destroy(&at);
        if (!ok) run_node(id + k);           // could not start a thread: run that subtree here (work is pulled from a queue)
    }
    g_fn(g_ctx, id);
    if (id) g_done.fetch_add(1, std::memory_order_release);
}
template <class F> static void run_parallel(int n, F& f) {
    g_n = n; g_ctx = &f; g_fn = [](void* c, int id) { (*static_cast<F*>(c))(id); };
    g_done.store(0, std::memory_order_relaxed);
    run_node(0);
    while (g_done.load(std::memory_order_acquire) < n - 1) _mm_pause();
}

// ---- Minimal store opener ---------------------------------------------------------------------------------------
// Same catalog grammar and file layout as adb::Store (CATALOG.md §2, §7), but it only looks at the lines this query
// needs (2 table lines, 6 column lines, 2 orders facts), parses them as string_views without allocating, reads the
// small .d/.z files with read() and mmaps the .v/.o files relative to a directory fd. adb::Store spent ~75 us
// building maps/strings for all ~170 catalog lines and mapping files by absolute path.
struct MiniTable { int64_t rows = -1, block = 0; };
static int g_dfd = -1;
static std::atomic<int> g_offBad{0};
[[noreturn]] static void die(const char* what, const std::string& x) {
    std::fprintf(stderr, "adb: %s %s\n", what, x.c_str()); std::exit(2);
}
static const void* map_file(const std::string& rel, size_t expect) {
    int fd = ::openat(g_dfd, rel.c_str(), O_RDONLY);
    if (fd < 0) die("cannot open", rel);
    struct stat st; if (fstat(fd, &st) != 0) die("cannot stat", rel);
    size_t n = (size_t)st.st_size;
    if (expect != (size_t)-1 && n != expect) die("unexpected size of", rel);
    if (n == 0) { ::close(fd); static const uint64_t zero[2] = {0, 0}; return zero; }
    void* p = mmap(nullptr, n, PROT_READ, MAP_SHARED, fd, 0);
    ::close(fd);
    if (p == MAP_FAILED) die("mmap failed", rel);
    return p;
}
static const void* read_file(const std::string& rel, size_t expect) {   // small files: read() into the heap
    int fd = ::openat(g_dfd, rel.c_str(), O_RDONLY);
    if (fd < 0) die("cannot open", rel);
    size_t n = expect;
    if (n == (size_t)-1) { struct stat st; if (fstat(fd, &st) != 0) die("cannot stat", rel); n = (size_t)st.st_size; }
    char* buf = (char*)std::malloc(n + 16);
    size_t got = 0;
    while (got < n) { ssize_t k = ::read(fd, buf + got, n - got); if (k <= 0) break; got += (size_t)k; }
    if (expect != (size_t)-1) { char extra; if (got != n || ::read(fd, &extra, 1) != 0) die("unexpected size of", rel); }
    else if (got != n) die("short read of", rel);
    ::close(fd);
    return buf;
}
static int64_t to_i64(std::string_view v) {
    bool neg = !v.empty() && v[0] == '-'; size_t i = neg ? 1 : 0; int64_t x = 0;
    for (; i < v.size(); i++) x = x * 10 + (v[i] - '0');
    return neg ? -x : x;
}
// Fill `c` from the key=value fields of its catalog line (everything after "<kind> <table> <name> ").
static void open_column(adb::Column& c, std::string_view fields, const MiniTable& t, const char* table, const char* name,
                        bool want_zone) {
    c.table = table; c.name = name;
    bool zone = false; std::string_view enc;
    c.n = t.rows;
    size_t i = 0;
    while (i < fields.size()) {
        while (i < fields.size() && fields[i] == ' ') i++;
        size_t j = i; while (j < fields.size() && fields[j] != ' ') j++;
        std::string_view tok = fields.substr(i, j - i); i = j;
        size_t e = tok.find('='); if (e == std::string_view::npos) continue;
        std::string_view k = tok.substr(0, e), v = tok.substr(e + 1);
        if (k == "enc") enc = v;
        else if (k == "width") c.width = (int)to_i64(v);
        else if (k == "n") c.n = to_i64(v);
        else if (k == "sorted") c.sorted = v == "1";
        else if (k == "zone") zone = v == "1";
        else if (k == "min") c.min = to_i64(v);
        else if (k == "max") c.max = to_i64(v);
    }
    c.enc = enc == "int" ? adb::Enc::Int : enc == "char1" ? adb::Enc::Char1 : enc == "dict" ? adb::Enc::Dict
          : enc == "str" ? adb::Enc::Str : adb::Enc::FixStr;
    const std::string base = std::string(table) + "/" + name;
    switch (c.enc) {
        case adb::Enc::Int: case adb::Enc::Char1: case adb::Enc::FixStr:
            c.values = map_file(base + ".v", (size_t)c.n * (size_t)c.width); break;
        case adb::Enc::Dict: {
            c.values = map_file(base + ".v", (size_t)c.n * (size_t)c.width);
            auto d = (const uint32_t*)read_file(base + ".d", (size_t)-1);
            c.dict_n = d[0]; c.dict_off = d + 1; c.dict_bytes = (const char*)(d + 2 + c.dict_n);
            break;
        }
        case adb::Enc::Str:
            c.offsets = map_file(base + ".o", (size_t)(c.n + 1) * (size_t)c.width);
            c.values = map_file(base + ".v", (size_t)-1); break;
    }
    if (zone && want_zone) {
        c.block_rows = t.block; c.nblocks = c.n == 0 ? 0 : (c.n + t.block - 1) / t.block;
        c.zone = (const int64_t*)read_file(base + ".z", (size_t)c.nblocks * 16);
    }
}

int main(int argc, char** argv) {
    if (argc != 7) { std::fprintf(stderr, "usage: %s <store_dir> <num_threads> <shipmode1> <shipmode2> <date_from> <date_to>\n", argv[0]); return 2; }
    int T = std::atoi(argv[2]); if (T < 1) T = 1;
    const std::string p1 = argv[3], p2 = argv[4];
    int64_t A, B;
    if (!parse_date(argv[5], A) || !parse_date(argv[6], B)) { std::fprintf(stderr, "bad date parameter\n"); return 2; }

    // ---- open the store: catalog lines needed by this query only ----
    g_dfd = ::open(argv[1], O_RDONLY | O_DIRECTORY);
    if (g_dfd < 0) die("cannot open store", argv[1]);
    const char* cat = (const char*)read_file("catalog.txt", (size_t)-1);
    size_t catn; { struct stat st; if (fstatat(g_dfd, "catalog.txt", &st, 0) != 0) die("cannot stat", "catalog.txt"); catn = (size_t)st.st_size; }
    MiniTable L, O;
    std::string_view f_SM, f_SD, f_CD, f_RD, f_OKR, f_OP;
    bool h_SM = false, h_SD = false, h_CD = false, h_RD = false, h_OKR = false, h_OP = false;
    std::string_view o_pk, o_pk_unique, f_OFF, o_li_offsets, l_clustered;
    bool h_OFF = false;
    bool have_pk = false;
    {
        std::string_view all(cat, catn);
        size_t i = 0;
        auto table_fields = [](MiniTable& t, std::string_view f) {
            size_t a = 0;
            while (a < f.size()) {
                while (a < f.size() && f[a] == ' ') a++;
                size_t b = a; while (b < f.size() && f[b] != ' ') b++;
                std::string_view tok = f.substr(a, b - a); a = b;
                if (tok.substr(0, 5) == "rows=") t.rows = to_i64(tok.substr(5));
                else if (tok.substr(0, 6) == "block=") t.block = to_i64(tok.substr(6));
            }
        };
        while (i < all.size()) {
            size_t j = all.find('\n', i); if (j == std::string_view::npos) j = all.size();
            std::string_view l = all.substr(i, j - i); i = j + 1;
            auto starts = [&](std::string_view pfx) { return l.size() >= pfx.size() && l.substr(0, pfx.size()) == pfx; };
            if (starts("table lineitem ")) table_fields(L, l.substr(15));
            else if (starts("table orders ")) table_fields(O, l.substr(13));
            else if (starts("col lineitem l_shipmode ")) { f_SM = l.substr(24); h_SM = true; }
            else if (starts("col lineitem l_shipdate ")) { f_SD = l.substr(24); h_SD = true; }
            else if (starts("col lineitem l_commitdate ")) { f_CD = l.substr(26); h_CD = true; }
            else if (starts("col lineitem l_receiptdate ")) { f_RD = l.substr(27); h_RD = true; }
            else if (starts("rowid lineitem l_orderkey_row ")) { f_OKR = l.substr(30); h_OKR = true; }
            else if (starts("col orders o_orderpriority ")) { f_OP = l.substr(27); h_OP = true; }
            else if (starts("fact orders pk=")) { o_pk = l.substr(15); have_pk = true; }
            else if (starts("fact orders pk_unique=")) o_pk_unique = l.substr(22);
            else if (starts("aux orders li_offsets ")) { f_OFF = l.substr(22); h_OFF = true; }
            else if (starts("fact orders li_offsets=")) o_li_offsets = l.substr(23);
            else if (starts("fact lineitem clustered_by_order=")) l_clustered = l.substr(33);
        }
    }
    auto trim = [](std::string_view v) { while (!v.empty() && (v.back() == ' ' || v.back() == '\r' || v.back() == '\t')) v.remove_suffix(1); return v; };
    if (L.rows < 0 || O.rows < 0) die("catalog lacks table", "lineitem/orders");
    if (!(h_SM && h_SD && h_CD && h_RD && h_OP)) die("catalog lacks a needed column of", "lineitem/orders");
    if (!h_OKR) violated("lineitem.l_orderkey_row missing");
    // o_orderkey unique => the rowid join equals the SQL join (at most one order per lineitem).
    if (!have_pk || trim(o_pk) != "o_orderkey" || trim(o_pk_unique) != "1") violated("orders.o_orderkey not verified unique");
    if (L.block <= 0) L.block = 16384;
    if (O.block <= 0) O.block = 16384;
    static adb::Column SM, SD, CD, RD, OKR, OP;
    open_column(SM, f_SM, L, "lineitem", "l_shipmode", true);
    open_column(SD, f_SD, L, "lineitem", "l_shipdate", false);
    open_column(CD, f_CD, L, "lineitem", "l_commitdate", false);
    open_column(RD, f_RD, L, "lineitem", "l_receiptdate", true);
    open_column(OKR, f_OKR, L, "lineitem", "l_orderkey_row", false);
    open_column(OP, f_OP, O, "orders", "o_orderpriority", false);
    // orders.li_offsets (CSR of lineitem rows per order) is used only behind facts li_offsets=1 and
    // clustered_by_order=1 plus a per-block consistency check against l_orderkey_row (see the kernel).
    static adb::Column OFF;
    const bool offFacts = h_OFF && trim(o_li_offsets) == "1" && trim(l_clustered) == "1";
    if (offFacts) open_column(OFF, f_OFF, O, "orders", "li_offsets", false);
    const int64_t nL = L.rows, nO = O.rows;
    if (OKR.enc != adb::Enc::Int || OKR.width != 4) violated("l_orderkey_row not int32");
    const int32_t* okr = OKR.data<int32_t>();

    // Groups: 1 = rows with shipmode == p1, 2 = shipmode == p2 (only if p2 != p1).
    const bool same = (p1 == p2);
    std::string gname[3] = {"", p1, p2};
    const int64_t BR = L.block;
    const int64_t nblk = (nL + BR - 1) / BR;

    // Priority classification per order (dict fast path: lut by code).
    auto is_high = [](std::string_view s) { return s == "1-URGENT" || s == "2-HIGH"; };

    const bool zr = RD.zone && RD.nblocks == nblk;
    const bool fast = SM.enc == adb::Enc::Dict && SM.width == 1 && OP.enc == adb::Enc::Dict && OP.width == 1 &&
                      SD.enc == adb::Enc::Int && SD.width == 2 && CD.enc == adb::Enc::Int && CD.width == 2 &&
                      RD.enc == adb::Enc::Int && RD.width == 2 && zr;
    // Fast path: distinct present group strings -> dict codes. Group 1 = first present string, group 2 = second.
    int64_t c1 = -1, c2 = -1;
    if (fast) {
        c1 = SM.dict_find(p1); c2 = same ? -1 : SM.dict_find(p2);
        if (c1 < 0 && c2 < 0) { std::fflush(stdout); _exit(0); }          // no row can match: empty result
        if (c1 < 0) { c1 = c2; c2 = -1; gname[1] = gname[2]; }
    }
    const int64_t cmin = c2 >= 0 ? std::min(c1, c2) : c1, cmax = c2 >= 0 ? std::max(c1, c2) : c1;
    const bool zs = fast && SM.zone && SM.nblocks == nblk;

    // Candidate blocks via zone maps (always valid if present: exact min/max per block).
    std::vector<int32_t> blocks; blocks.reserve(nblk);
    for (int64_t b = 0; b < nblk; b++) {
        if (zr && (RD.zone_max(b) < A || RD.zone_min(b) >= B)) continue;
        if (zs && (cmax < SM.zone_min(b) || cmin > SM.zone_max(b))) continue;
        blocks.push_back((int32_t)b);
    }

    Counts total{}; 
    std::atomic<int64_t> next{0};
    const int64_t nb = (int64_t)blocks.size();
    // Thread spawn (~tens of us) only pays off with several blocks (~8 us each) per thread.
    const int64_t kMinBlocksPerThread = 8;
    int nt = (int)std::min<int64_t>(std::min(T, kMaxThreads), std::max<int64_t>(1, (nb + kMinBlocksPerThread - 1) / kMinBlocksPerThread));
    std::vector<Counts> part(nt);

    if (fast) {
        const bool has2 = c2 >= 0;
        // High priority = code of '1-URGENT' or '2-HIGH' (dict codes are unique per string).
        const int64_t h1 = OP.dict_find("1-URGENT"), h2 = OP.dict_find("2-HIGH");
        const bool anyHigh = h1 >= 0 || h2 >= 0;
        const uint8_t hv1 = (uint8_t)(h1 >= 0 ? h1 : h2), hv2 = (uint8_t)(h2 >= 0 ? h2 : h1);
        const uint8_t* sm = SM.data<uint8_t>();
        const int16_t* sd = SD.data<int16_t>();
        const int16_t* cd = CD.data<int16_t>();
        const int16_t* rd = RD.data<int16_t>();
        const uint8_t* op = OP.data<uint8_t>();
        const uint8_t smc1 = (uint8_t)c1, smc2 = (uint8_t)(has2 ? c2 : c1);
        // l_orderkey_row sorted (catalog fact) => the orders rows of the hits in a 64-row chunk lie in
        // [okr[first hit], okr[last hit]]; if that span is < 64 rows, the priorities are one 64-byte window of
        // o_orderpriority, permuted with vpermb. Otherwise (or if not sorted) the chunk takes the per-hit path.
        const bool okrSorted = OKR.sorted;
        // Offsets path: per 64-row chunk the priority of every row comes from orders.li_offsets instead of
        // l_orderkey_row (4 bytes/row -> ~1 byte/row of memory traffic; the scan is bandwidth-bound).
        // Cursor c = orders row containing lineitem row i. For the next 32 orders, lane k has start
        // p_k = off[c+1+k] - i. "High" flips at order c+1+k iff high(c+1+k) != high(c+k): set bit p_k of T
        // (XOR, so several orders starting at the same row -- empty orders -- combine correctly). The high mask
        // of the chunk is prefix_xor(T) (carry-less multiply by all-ones), inverted if order c is high.
        const bool useOff = offFacts && OFF.enc == adb::Enc::Int && OFF.width == 4 && OFF.n == nO + 1 && nO > 0;
        const int32_t* off = useOff ? OFF.data<int32_t>() : nullptr;
        auto worker = [&](int t) {
            int64_t cnt[3][2] = {{0, 0}, {0, 0}, {0, 0}};
            int64_t tot1 = 0, hi1 = 0, tot2 = 0, hi2 = 0;
            auto hit = [&](int64_t i, int g) {
                int32_t r = okr[i];
                if ((uint32_t)r < (uint32_t)nO) { uint8_t c = op[r]; cnt[g][anyHigh && (c == hv1 || c == hv2)]++; }
            };
            for (;;) {
                int64_t k = next.fetch_add(1, std::memory_order_relaxed);
                if (k >= nb) break;
                int64_t b = blocks[k];
                int64_t b0 = b * BR, b1 = std::min(nL, b0 + BR);
                // Range tests are exact no-ops unless the block straddles a bound; a straddled bound lies in
                // (zmin, zmax] and so fits in int16. Test r >= A16 and r <= Bm1 (= B-1).
                const int16_t A16 = RD.zone_min(b) < A ? (int16_t)A : (int16_t)INT16_MIN;
                const int16_t Bm1 = RD.zone_max(b) >= B ? (int16_t)(B - 1) : (int16_t)INT16_MAX;
#ifdef __AVX512VBMI__
                const __m512i v1 = _mm512_set1_epi8((char)smc1), v2 = _mm512_set1_epi8((char)smc2);
                const __m512i vA = _mm512_set1_epi16(A16), vB = _mm512_set1_epi16(Bm1);
                const __m512i vh1 = _mm512_set1_epi8((char)hv1), vh2 = _mm512_set1_epi8((char)hv2);
                // c = orders row containing lineitem row b0 = upper_bound(off[0..nO], b0) - 1 (off non-decreasing).
                // Searched near the proportional estimate first; full range if the bracket does not hold.
                int64_t c = -1;
                if (useOff) {
                    int64_t est = (int64_t)((__int128)b0 * nO / (nL > 0 ? nL : 1));
                    int64_t lo = std::max<int64_t>(0, est - 2048), hi = std::min<int64_t>(nO + 1, est + 2048);
                    if (!(off[lo] <= b0 && (hi == nO + 1 || off[hi - 1] > b0))) { lo = 0; hi = nO + 1; }
                    c = (int64_t)(std::upper_bound(off + lo, off + hi, (int32_t)b0) - off) - 1;
                }
                if (useOff && c >= 0 && c < nO && off[c] <= b0 && b0 < off[c + 1]) {
                    int64_t bt1 = 0, bh1 = 0, bt2 = 0, bh2 = 0, cLast = -1, iLast = b0;
                    const __m512i v64 = _mm512_set1_epi32(64), v63 = _mm512_set1_epi32(63), one = _mm512_set1_epi64(1);
                    for (int64_t i = b0; i < b1; i += 64) {
                        cLast = c; iLast = i;
                        // ---- high-priority mask H of rows i..i+63 ----
                        const __m512i vi = _mm512_set1_epi32((int32_t)i);
                        uint64_t Tm = 0; bool s0 = false, first = true;
                        for (;;) {
                            const int64_t availOp = nO - c;                          // op[c .. nO)
                            const __mmask64 om = availOp >= 64 ? ~(__mmask64)0 : (((__mmask64)1 << availOp) - 1);
                            const __m512i ob = _mm512_maskz_loadu_epi8(om, op + c);
                            const uint64_t F = anyHigh ? (uint64_t)(_mm512_cmpeq_epi8_mask(ob, vh1) | _mm512_cmpeq_epi8_mask(ob, vh2)) : 0;
                            if (first) { s0 = F & 1; first = false; }
                            const uint32_t tog = (uint32_t)(F ^ (F >> 1));                // bit k: high(c+1+k) != high(c+k)
                            const int64_t availOff = nO - c;                         // off[c+1 .. nO]
                            const uint32_t lmo = availOff >= 32 ? 0xFFFFFFFFu : ((1u << availOff) - 1);
                            const __m512i p0 = _mm512_sub_epi32(_mm512_maskz_loadu_epi32((__mmask16)lmo, off + c + 1), vi);
                            const __m512i p1 = _mm512_sub_epi32(_mm512_maskz_loadu_epi32((__mmask16)(lmo >> 16), off + c + 17), vi);
                            const uint32_t le64 = ((uint32_t)_mm512_cmple_epi32_mask(p0, v64) | ((uint32_t)_mm512_cmple_epi32_mask(p1, v64) << 16)) & lmo;
                            const uint32_t le63 = ((uint32_t)_mm512_cmple_epi32_mask(p0, v63) | ((uint32_t)_mm512_cmple_epi32_mask(p1, v63) << 16)) & lmo;
                            const uint32_t tm = le63 & tog;
                            if (tm) {
                                const __m512i q0 = _mm512_cvtepu32_epi64(_mm512_castsi512_si256(p0));
                                const __m512i q1 = _mm512_cvtepu32_epi64(_mm512_extracti64x4_epi64(p0, 1));
                                const __m512i q2 = _mm512_cvtepu32_epi64(_mm512_castsi512_si256(p1));
                                const __m512i q3 = _mm512_cvtepu32_epi64(_mm512_extracti64x4_epi64(p1, 1));
                                __m512i x = _mm512_maskz_sllv_epi64((__mmask8)tm, one, q0);
                                x = _mm512_xor_si512(x, _mm512_maskz_sllv_epi64((__mmask8)(tm >> 8), one, q1));
                                x = _mm512_xor_si512(x, _mm512_maskz_sllv_epi64((__mmask8)(tm >> 16), one, q2));
                                x = _mm512_xor_si512(x, _mm512_maskz_sllv_epi64((__mmask8)(tm >> 24), one, q3));
                                const __m256i y = _mm256_xor_si256(_mm512_castsi512_si256(x), _mm512_extracti64x4_epi64(x, 1));
                                const __m128i z = _mm_xor_si128(_mm256_castsi256_si128(y), _mm256_extracti128_si256(y, 1));
                                Tm ^= (uint64_t)_mm_cvtsi128_si64(z) ^ (uint64_t)_mm_extract_epi64(z, 1);
                            }
                            if (le64 == 0xFFFFFFFFu) { c += 32; continue; }          // > 32 order starts in this chunk
                            c += __builtin_popcount(le64);                           // order containing row i+64
                            break;
                        }
                        uint64_t H = (uint64_t)_mm_cvtsi128_si64(_mm_clmulepi64_si128(_mm_cvtsi64_si128((long long)Tm), _mm_set1_epi8(-1), 0x00));
                        if (s0) H = ~H;
                        // ---- filters ----
                        const int64_t rem = b1 - i;
                        const __mmask64 lm = rem >= 64 ? ~(__mmask64)0 : (((__mmask64)1 << rem) - 1);
                        const __m512i s = _mm512_maskz_loadu_epi8(lm, sm + i);
                        const uint64_t m1 = _mm512_mask_cmpeq_epi8_mask(lm, s, v1);
                        const uint64_t m2 = has2 ? (uint64_t)_mm512_mask_cmpeq_epi8_mask(lm, s, v2) : 0;
                        if (!(m1 | m2)) continue;
                        const __mmask32 l0 = (__mmask32)lm, l1 = (__mmask32)(lm >> 32);
                        const __m512i s0v = _mm512_maskz_loadu_epi16(l0, sd + i), s1v = _mm512_maskz_loadu_epi16(l1, sd + i + 32);
                        const __m512i c0 = _mm512_maskz_loadu_epi16(l0, cd + i), c1v = _mm512_maskz_loadu_epi16(l1, cd + i + 32);
                        const __m512i r0 = _mm512_maskz_loadu_epi16(l0, rd + i), r1 = _mm512_maskz_loadu_epi16(l1, rd + i + 32);
                        __mmask32 d0 = _mm512_cmplt_epi16_mask(c0, r0);
                        d0 = _mm512_mask_cmplt_epi16_mask(d0, s0v, c0);
                        d0 = _mm512_mask_cmpge_epi16_mask(d0, r0, vA);
                        d0 = _mm512_mask_cmple_epi16_mask(d0, r0, vB);
                        __mmask32 d1 = _mm512_cmplt_epi16_mask(c1v, r1);
                        d1 = _mm512_mask_cmplt_epi16_mask(d1, s1v, c1v);
                        d1 = _mm512_mask_cmpge_epi16_mask(d1, r1, vA);
                        d1 = _mm512_mask_cmple_epi16_mask(d1, r1, vB);
                        const uint64_t md = (uint64_t)d0 | ((uint64_t)d1 << 32);
                        const uint64_t g1 = m1 & md, g2 = m2 & md;
                        bt1 += __builtin_popcountll(g1); bh1 += __builtin_popcountll(g1 & H);
                        bt2 += __builtin_popcountll(g2); bh2 += __builtin_popcountll(g2 & H);
                    }
                    // Self-check of the cursor chain: at the last chunk it must still contain that chunk's first row.
                    if (cLast >= 0 && cLast < nO && off[cLast] <= iLast && iLast < off[cLast + 1]) { tot1 += bt1; hi1 += bh1; tot2 += bt2; hi2 += bh2; continue; }
                    g_offBad.store(1, std::memory_order_relaxed);             // fall through: redo block via l_orderkey_row
                }
                for (int64_t i = b0; i < b1; i += 64) {
                    const int64_t rem = b1 - i;
                    const __mmask64 lm = rem >= 64 ? ~(__mmask64)0 : (((__mmask64)1 << rem) - 1);
                    const __m512i s = _mm512_maskz_loadu_epi8(lm, sm + i);
                    const uint64_t m1 = _mm512_mask_cmpeq_epi8_mask(lm, s, v1);
                    const uint64_t m2 = has2 ? (uint64_t)_mm512_mask_cmpeq_epi8_mask(lm, s, v2) : 0;
                    if (!(m1 | m2)) continue;
                    const __mmask32 l0 = (__mmask32)lm, l1 = (__mmask32)(lm >> 32);
                    const __m512i s0 = _mm512_maskz_loadu_epi16(l0, sd + i), s1 = _mm512_maskz_loadu_epi16(l1, sd + i + 32);
                    const __m512i c0 = _mm512_maskz_loadu_epi16(l0, cd + i), c1v = _mm512_maskz_loadu_epi16(l1, cd + i + 32);
                    const __m512i r0 = _mm512_maskz_loadu_epi16(l0, rd + i), r1 = _mm512_maskz_loadu_epi16(l1, rd + i + 32);
                    __mmask32 d0 = _mm512_cmplt_epi16_mask(c0, r0);
                    d0 = _mm512_mask_cmplt_epi16_mask(d0, s0, c0);
                    d0 = _mm512_mask_cmpge_epi16_mask(d0, r0, vA);
                    d0 = _mm512_mask_cmple_epi16_mask(d0, r0, vB);
                    __mmask32 d1 = _mm512_cmplt_epi16_mask(c1v, r1);
                    d1 = _mm512_mask_cmplt_epi16_mask(d1, s1, c1v);
                    d1 = _mm512_mask_cmpge_epi16_mask(d1, r1, vA);
                    d1 = _mm512_mask_cmple_epi16_mask(d1, r1, vB);
                    const uint64_t md = (uint64_t)d0 | ((uint64_t)d1 << 32);
                    const uint64_t g1 = m1 & md, g2 = m2 & md, g = g1 | g2;
                    if (!g) continue;
                    const int f = __builtin_ctzll(g), l = 63 - __builtin_clzll(g);
                    const int32_t lo = okr[i + f], hi = okr[i + l];
                    if (okrSorted && lo >= 0 && hi < nO && hi - lo < 64) {
                        const __m512i vlo = _mm512_set1_epi32(lo);
                        const __m128i x0 = _mm512_cvtepi32_epi8(_mm512_sub_epi32(_mm512_maskz_loadu_epi32((__mmask16)lm, okr + i), vlo));
                        const __m128i x1 = _mm512_cvtepi32_epi8(_mm512_sub_epi32(_mm512_maskz_loadu_epi32((__mmask16)(lm >> 16), okr + i + 16), vlo));
                        const __m128i x2 = _mm512_cvtepi32_epi8(_mm512_sub_epi32(_mm512_maskz_loadu_epi32((__mmask16)(lm >> 32), okr + i + 32), vlo));
                        const __m128i x3 = _mm512_cvtepi32_epi8(_mm512_sub_epi32(_mm512_maskz_loadu_epi32((__mmask16)(lm >> 48), okr + i + 48), vlo));
                        const __m256i ya = _mm256_inserti128_si256(_mm256_castsi128_si256(x0), x1, 1);
                        const __m256i yb = _mm256_inserti128_si256(_mm256_castsi128_si256(x2), x3, 1);
                        const __m512i idx = _mm512_inserti64x4(_mm512_castsi256_si512(ya), yb, 1);
                        const int64_t avail = nO - lo;
                        const __mmask64 wm = avail >= 64 ? ~(__mmask64)0 : (((__mmask64)1 << avail) - 1);
                        const __m512i win = _mm512_maskz_loadu_epi8(wm, op + lo);
                        const __m512i pr = _mm512_permutexvar_epi8(idx, win);
                        const uint64_t hm = anyHigh ? (uint64_t)(_mm512_cmpeq_epi8_mask(pr, vh1) | _mm512_cmpeq_epi8_mask(pr, vh2)) : 0;
                        tot1 += __builtin_popcountll(g1); hi1 += __builtin_popcountll(g1 & hm);
                        tot2 += __builtin_popcountll(g2); hi2 += __builtin_popcountll(g2 & hm);
                    } else {
                        for (uint64_t x = g1; x; x &= x - 1) hit(i + __builtin_ctzll(x), 1);
                        for (uint64_t x = g2; x; x &= x - 1) hit(i + __builtin_ctzll(x), 2);
                    }
                }
#else
                for (int64_t i = b0; i < b1; i++) {
                    uint8_t s = sm[i];
                    int grp = s == smc1 ? 1 : (has2 && s == smc2 ? 2 : 0);
                    if (grp && cd[i] < rd[i] && sd[i] < cd[i] && rd[i] >= A16 && rd[i] <= Bm1) hit(i, grp);
                }
#endif
            }
            cnt[1][1] += hi1; cnt[1][0] += tot1 - hi1;
            cnt[2][1] += hi2; cnt[2][0] += tot2 - hi2;
            std::memcpy(part[t].c, cnt, sizeof cnt);
        };
        run_parallel(nt, worker);
    } else {
        // Generic path: any encodings/widths, values via get()/str().
        std::vector<uint8_t> glut, hlut;
        if (SM.enc == adb::Enc::Dict) {
            glut.assign(SM.dict_n, 0);
            int64_t c1 = SM.dict_find(p1), c2 = SM.dict_find(p2);
            if (c2 >= 0 && !same) glut[c2] = 2;
            if (c1 >= 0) glut[c1] = 1;
        }
        if (OP.enc == adb::Enc::Dict) {
            hlut.resize(OP.dict_n);
            for (uint32_t c = 0; c < OP.dict_n; c++) hlut[c] = is_high(OP.dict_value(c)) ? 1 : 0;
        }
        auto worker = [&](int t) {
            int64_t cnt[3][2] = {{0, 0}, {0, 0}, {0, 0}};
            for (;;) {
                int64_t k = next.fetch_add(1, std::memory_order_relaxed);
                if (k >= nb) break;
                int64_t b = blocks[k];
                int64_t b0 = b * BR, b1 = std::min(nL, b0 + BR);
                for (int64_t i = b0; i < b1; i++) {
                    int64_t r = RD.get(i);
                    if (r < A || r >= B) continue;
                    int64_t c = CD.get(i);
                    if (!(c < r) || !(SD.get(i) < c)) continue;
                    int g;
                    if (SM.enc == adb::Enc::Dict) g = glut[SM.get(i)];
                    else { std::string_view s = SM.str(i); g = s == p1 ? 1 : (s == p2 ? 2 : 0); }
                    if (!g) continue;
                    int64_t o = okr[i];
                    if (o < 0 || o >= nO) continue;
                    int h = OP.enc == adb::Enc::Dict ? hlut[OP.get(o)] : (is_high(OP.str(o)) ? 1 : 0);
                    cnt[g][h]++;
                }
            }
            std::memcpy(part[t].c, cnt, sizeof cnt);
        };
        run_parallel(nt, worker);
    }
    for (int t = 0; t < nt; t++)
        for (int g = 0; g < 3; g++)
            for (int h = 0; h < 2; h++) total.c[g][h] += part[t].c[g][h];

    // Output groups with at least one row, ordered by shipmode bytes.
    struct Row { std::string k; int64_t hi, lo; };
    std::vector<Row> out;
    for (int g = 1; g <= 2; g++)
        if (total.c[g][0] + total.c[g][1] > 0) out.push_back({gname[g], total.c[g][1], total.c[g][0]});
    if (out.size() == 2 && out[1].k < out[0].k) std::swap(out[0], out[1]);
    std::string s;
    for (auto& r : out) { s += r.k; s += '|'; s += std::to_string(r.hi); s += '|'; s += std::to_string(r.lo); s += '\n'; }
    std::fwrite(s.data(), 1, s.size(), stdout);
    std::fflush(stdout);
    _exit(0);   // skip unmapping / destructors
}
