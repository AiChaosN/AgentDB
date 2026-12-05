// load.cpp -- AgentDB loader:  ./load <csv_dir> <store_dir> <num_threads>
// Parses the 8 TPC-H style .tbl files (format contract: DATA.md), reorders rows, encodes columns and writes a
// columnar store described by <store_dir>/catalog.txt (format: CATALOG.md, reader: store.h).
#include "store.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cerrno>
#include <cstdarg>
#include <condition_variable>
#include <functional>
#include <immintrin.h>
#include <limits>
#include <mutex>
#include <thread>

using namespace std;

static int NT = 1;                       // max threads (including the main thread)
static const int64_t BLOCK = 16384;      // zone-map block (rows)
static const uint32_t DICT_LIMIT = 65535;

[[noreturn]] static void die(const char* fmt, ...) {
    va_list ap; va_start(ap, fmt); fprintf(stderr, "load: "); vfprintf(stderr, fmt, ap); fprintf(stderr, "\n"); va_end(ap);
    exit(1);
}

// ------------------------------------------------------------------------------------------------
// threads
// ------------------------------------------------------------------------------------------------
// Persistent pool: NT-1 workers + the calling thread. par(n, f) runs f(0..n-1) with dynamic scheduling.
static thread_local bool IN_WORKER = false;
struct Pool {
    vector<thread> th; mutex m; condition_variable cv, cvd;
    const function<void(int64_t)>* job = nullptr; int64_t ntasks = 0; atomic<int64_t> next{0};
    uint64_t gen = 0; int busy = 0; bool stop = false;
    void start(int nworkers) { for (int i = 0; i < nworkers; i++) th.emplace_back([this] { IN_WORKER = true; loop(); }); }
    void loop() {
        uint64_t seen = 0;
        for (;;) {
            const function<void(int64_t)>* j; int64_t nt;
            { unique_lock<mutex> l(m); cv.wait(l, [&] { return stop || gen != seen; }); if (stop) return; seen = gen; j = job; nt = ntasks; }
            int64_t i; while ((i = next.fetch_add(1, memory_order_relaxed)) < nt) (*j)(i);
            { lock_guard<mutex> l(m); if (--busy == 0) cvd.notify_one(); }
        }
    }
    void run(int64_t n, const function<void(int64_t)>& f) {
        { lock_guard<mutex> l(m); job = &f; ntasks = n; next = 0; busy = (int)th.size(); gen++; }
        cv.notify_all();
        int64_t i; while ((i = next.fetch_add(1, memory_order_relaxed)) < n) f(i);
        unique_lock<mutex> l(m); cvd.wait(l, [&] { return busy == 0; });
    }
    void shutdown() { { lock_guard<mutex> l(m); stop = true; } cv.notify_all(); for (auto& t : th) t.join(); th.clear(); }
};
static Pool POOL;
template <class F> static void par(int64_t ntasks, F&& f) {
    if (ntasks <= 0) return;
    if (ntasks == 1 || POOL.th.empty() || IN_WORKER) { for (int64_t i = 0; i < ntasks; i++) f(i); return; }
    function<void(int64_t)> fn = [&](int64_t i) { f(i); };
    POOL.run(ntasks, fn);
}
static int64_t nparts(int64_t n, int64_t grain = 1 << 16) {
    return max<int64_t>(1, min<int64_t>((int64_t)NT * 4, (n + grain - 1) / grain));
}

// ------------------------------------------------------------------------------------------------
// memory: anonymous mmap (zero-filled, huge pages when large), move-only
// ------------------------------------------------------------------------------------------------
template <class T> struct Buf {
    T* p = nullptr; size_t n = 0, bytes = 0;
    Buf() {}
    explicit Buf(size_t cnt) { alloc(cnt); }
    void alloc(size_t cnt) {
        release(); n = cnt; bytes = max<size_t>(cnt * sizeof(T), 64);
        void* m = mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
        if (m == MAP_FAILED) die("out of memory (%zu bytes)", bytes);
        if (bytes >= (4u << 20)) madvise(m, bytes, MADV_HUGEPAGE);
        p = (T*)m;
    }
    void release() { if (p) munmap(p, bytes); p = nullptr; n = 0; bytes = 0; }
    ~Buf() { release(); }
    Buf(const Buf&) = delete; Buf& operator=(const Buf&) = delete;
    Buf(Buf&& o) noexcept { swap(p, o.p); swap(n, o.n); swap(bytes, o.bytes); }
    Buf& operator=(Buf&& o) noexcept { release(); swap(p, o.p); swap(n, o.n); swap(bytes, o.bytes); return *this; }
    T& operator[](size_t i) { return p[i]; }
    const T& operator[](size_t i) const { return p[i]; }
};

// ------------------------------------------------------------------------------------------------
// output files (written in parallel at the end of every table) and catalog lines
// ------------------------------------------------------------------------------------------------
struct Pending { string path; shared_ptr<void> keep; const void* data; size_t bytes; };
static vector<Pending> pending;
static string STORE;

template <class T> static void add_file(const string& rel, shared_ptr<Buf<T>> b, size_t bytes) {
    pending.push_back({STORE + "/" + rel, b, b->p, bytes});
}
static void add_file_vec(const string& rel, shared_ptr<vector<char>> v) {
    pending.push_back({STORE + "/" + rel, v, v->data(), v->size()});
}
static void write_whole(const string& path, const void* data, size_t bytes) {
    int fd = ::open(path.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0644);
    if (fd < 0) die("cannot create %s: %s", path.c_str(), strerror(errno));
    const char* p = (const char*)data;
    while (bytes) {
        ssize_t w = ::write(fd, p, min<size_t>(bytes, 1u << 30));
        if (w < 0) { if (errno == EINTR) continue; die("write %s: %s", path.c_str(), strerror(errno)); }
        p += w; bytes -= (size_t)w;
    }
    ::close(fd);
}
static bool VERBOSE = false;
static chrono::steady_clock::time_point TSTART;
static void phase(const char* what) {
    if (VERBOSE) fprintf(stderr, "  %8.3f s  %s\n", chrono::duration<double>(chrono::steady_clock::now() - TSTART).count(), what);
}
static void flush_files() {
    phase("  (columns encoded)");
    // biggest first for better balance
    sort(pending.begin(), pending.end(), [](const Pending& a, const Pending& b) { return a.bytes > b.bytes; });
    par((int64_t)pending.size(), [&](int64_t i) { write_whole(pending[i].path, pending[i].data, pending[i].bytes); });
    pending.clear();
    phase("  (files written)");
}

struct TMeta { int64_t rows = 0; vector<string> cols, rowids, aux, facts; string exc; };
static map<string, TMeta> tmeta;
static vector<string> torder;
static void fact(const string& t, const string& k, const string& v) { tmeta[t].facts.push_back("fact " + t + " " + k + "=" + v); }
static void fact(const string& t, const string& k, int64_t v) { fact(t, k, to_string(v)); }

// ------------------------------------------------------------------------------------------------
// schema
// ------------------------------------------------------------------------------------------------
enum LT { INT32, INT64, DEC, DATE, CHAR1, STR };
struct ColDef { string name; LT t; string sql; int decl; };
struct TableDef { string name; vector<ColDef> cols; };
static const vector<TableDef> SCHEMA = {
    {"region", {{"r_regionkey", INT32, "INTEGER", 0}, {"r_name", STR, "CHAR", 25}, {"r_comment", STR, "VARCHAR", 152}}},
    {"nation", {{"n_nationkey", INT32, "INTEGER", 0}, {"n_name", STR, "CHAR", 25}, {"n_regionkey", INT32, "INTEGER", 0},
                {"n_comment", STR, "VARCHAR", 152}}},
    {"supplier", {{"s_suppkey", INT64, "BIGINT", 0}, {"s_name", STR, "CHAR", 25}, {"s_address", STR, "VARCHAR", 40},
                  {"s_nationkey", INT32, "INTEGER", 0}, {"s_phone", STR, "CHAR", 15}, {"s_acctbal", DEC, "DECIMAL", 0},
                  {"s_comment", STR, "VARCHAR", 101}}},
    {"customer", {{"c_custkey", INT64, "BIGINT", 0}, {"c_name", STR, "VARCHAR", 25}, {"c_address", STR, "VARCHAR", 40},
                  {"c_nationkey", INT32, "INTEGER", 0}, {"c_phone", STR, "CHAR", 15}, {"c_acctbal", DEC, "DECIMAL", 0},
                  {"c_mktsegment", STR, "CHAR", 10}, {"c_comment", STR, "VARCHAR", 117}}},
    {"part", {{"p_partkey", INT64, "BIGINT", 0}, {"p_name", STR, "VARCHAR", 55}, {"p_mfgr", STR, "CHAR", 25},
              {"p_brand", STR, "CHAR", 10}, {"p_type", STR, "VARCHAR", 25}, {"p_size", INT32, "INTEGER", 0},
              {"p_container", STR, "CHAR", 10}, {"p_retailprice", DEC, "DECIMAL", 0}, {"p_comment", STR, "VARCHAR", 23}}},
    {"partsupp", {{"ps_partkey", INT64, "BIGINT", 0}, {"ps_suppkey", INT64, "BIGINT", 0}, {"ps_availqty", INT64, "BIGINT", 0},
                  {"ps_supplycost", DEC, "DECIMAL", 0}, {"ps_comment", STR, "VARCHAR", 199}}},
    {"orders", {{"o_orderkey", INT64, "BIGINT", 0}, {"o_custkey", INT64, "BIGINT", 0}, {"o_orderstatus", CHAR1, "CHAR", 1},
                {"o_totalprice", DEC, "DECIMAL", 0}, {"o_orderdate", DATE, "DATE", 0}, {"o_orderpriority", STR, "CHAR", 15},
                {"o_clerk", STR, "CHAR", 15}, {"o_shippriority", INT32, "INTEGER", 0}, {"o_comment", STR, "VARCHAR", 79}}},
    {"lineitem", {{"l_orderkey", INT64, "BIGINT", 0}, {"l_partkey", INT64, "BIGINT", 0}, {"l_suppkey", INT64, "BIGINT", 0},
                  {"l_linenumber", INT64, "BIGINT", 0}, {"l_quantity", DEC, "DECIMAL", 0}, {"l_extendedprice", DEC, "DECIMAL", 0},
                  {"l_discount", DEC, "DECIMAL", 0}, {"l_tax", DEC, "DECIMAL", 0}, {"l_returnflag", CHAR1, "CHAR", 1},
                  {"l_linestatus", CHAR1, "CHAR", 1}, {"l_shipdate", DATE, "DATE", 0}, {"l_commitdate", DATE, "DATE", 0},
                  {"l_receiptdate", DATE, "DATE", 0}, {"l_shipinstruct", STR, "CHAR", 25}, {"l_shipmode", STR, "CHAR", 10},
                  {"l_comment", STR, "VARCHAR", 44}}},
};
static const TableDef& tdef(const string& n) { for (auto& t : SCHEMA) if (t.name == n) return t; die("no table %s", n.c_str()); }

// ------------------------------------------------------------------------------------------------
// parsing
// ------------------------------------------------------------------------------------------------
struct PCol { LT t; Buf<int64_t> i64; Buf<int32_t> i32; Buf<uint8_t> c1; Buf<uint64_t> s; };  // s: (file offset << 16) | len
struct Exc { int col; int64_t row; string text; };
struct Parsed {
    string name; int64_t n = 0; const char* base = nullptr; size_t size = 0;
    vector<PCol> cols; vector<Exc> exc;
    ~Parsed() { if (base && size) munmap((void*)base, size); }
    int idx(const string& c) const { auto& d = tdef(name); for (size_t i = 0; i < d.cols.size(); i++) if (d.cols[i].name == c) return (int)i; die("no col %s", c.c_str()); }
    PCol& col(const string& c) { return cols[idx(c)]; }
    string_view sv(uint64_t r) const { return string_view(base + (r >> 16), r & 0xffff); }
};

static int64_t count_nl(const char* p, const char* e) {
    int64_t c = 0;
#ifdef __AVX512BW__
    const __m512i nl = _mm512_set1_epi8('\n');
    while (p + 64 <= e) { c += __builtin_popcountll(_mm512_cmpeq_epi8_mask(_mm512_loadu_si512((const void*)p), nl)); p += 64; }
#endif
    while (p < e) c += (*p++ == '\n');
    return c;
}
static inline const char* find_ch(const char* p, const char* end, char ch) {
    const __m256i v = _mm256_set1_epi8(ch);
    while (p + 32 <= end) {
        uint32_t m = (uint32_t)_mm256_movemask_epi8(_mm256_cmpeq_epi8(_mm256_loadu_si256((const __m256i*)p), v));
        if (m) return p + __builtin_ctz(m);
        p += 32;
    }
    while (p < end && *p != ch) p++;
    if (p >= end) die("malformed input: missing delimiter");
    return p;
}

static unique_ptr<Parsed> parse_table(const string& csv_dir, const TableDef& def) {
    phase(("parse " + def.name).c_str());
    auto P = make_unique<Parsed>(); P->name = def.name;
    string path = csv_dir + "/" + def.name + ".tbl";
    int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) die("cannot open %s", path.c_str());
    struct stat st; fstat(fd, &st); size_t size = (size_t)st.st_size;
    const char* base = nullptr;
    if (size) {
        void* m = mmap(nullptr, size, PROT_READ, MAP_PRIVATE, fd, 0);
        if (m == MAP_FAILED) die("mmap %s", path.c_str());
        base = (const char*)m;
    }
    ::close(fd);
    P->base = base; P->size = size;
    if (size && base[size - 1] != '\n') die("%s: last line not terminated", path.c_str());
    // chunk boundaries at line starts
    int64_t nch = size ? max<int64_t>(1, min<int64_t>((int64_t)NT * 8, (int64_t)(size >> 16))) : 0;
    vector<size_t> b(nch + 1, size);
    if (nch) b[0] = 0;
    for (int64_t c = 1; c < nch; c++) {
        size_t s = (size_t)((__int128)size * c / nch);
        const char* q = (const char*)memchr(base + s - 1, '\n', size - (s - 1));
        b[c] = max(b[c - 1], (size_t)(q - base) + 1);
    }
    vector<int64_t> cnt(nch + 1, 0);
    par(nch, [&](int64_t c) {
        if (b[c + 1] > b[c]) adb::prefault(base + b[c], b[c + 1] - b[c]);
        cnt[c + 1] = count_nl(base + b[c], base + b[c + 1]);
    });
    for (int64_t c = 0; c < nch; c++) cnt[c + 1] += cnt[c];
    int64_t n = nch ? cnt[nch] : 0;
    if (n >= ((int64_t)1 << 31) - 1) die("table %s too large (rows must be < 2^31)", def.name.c_str());
    P->n = n;
    int nc = (int)def.cols.size();
    P->cols.resize(nc);
    for (int k = 0; k < nc; k++) {
        auto& pc = P->cols[k]; pc.t = def.cols[k].t;
        switch (pc.t) {
            case INT64: case DEC: pc.i64.alloc(n); break;
            case INT32: case DATE: pc.i32.alloc(n); break;
            case CHAR1: pc.c1.alloc(n); break;
            case STR: pc.s.alloc(n); break;
        }
    }
    vector<vector<Exc>> exc(nch);
    const char* fend = base + size;
    par(nch, [&](int64_t c) {
        const char* p = base + b[c];
        const char* e = base + b[c + 1];
        int64_t r = cnt[c];
        while (p < e) {
            for (int k = 0; k < nc; k++) {
                const char delim = (k == nc - 1) ? '\n' : '|';
                auto& pc = P->cols[k];
                const char* fs = p;
                switch (pc.t) {
                    case INT32: case INT64: {
                        bool neg = false; if (*p == '-') { neg = true; p++; }
                        const char* d0 = p; uint64_t v = 0;
                        while ((unsigned)(*p - '0') < 10u) { v = v * 10 + (unsigned)(*p - '0'); p++; }
                        if (p == d0 || *p != delim) die("%s row %ld col %d: bad integer", def.name.c_str(), (long)r, k);
                        if ((p - d0 > 1 && *d0 == '0') || (neg && v == 0)) exc[c].push_back({k, r, string(fs, p)});
                        int64_t sv = neg ? (int64_t)(0 - v) : (int64_t)v;
                        if (pc.t == INT32) pc.i32[r] = (int32_t)sv; else pc.i64[r] = sv;
                        p++;
                        break;
                    }
                    case DEC: {
                        bool neg = false; if (*p == '-') { neg = true; p++; }
                        const char* d0 = p; uint64_t v = 0;
                        while ((unsigned)(*p - '0') < 10u) { v = v * 10 + (unsigned)(*p - '0'); p++; }
                        if (p == d0 || p[0] != '.' || (unsigned)(p[1] - '0') > 9u || (unsigned)(p[2] - '0') > 9u || p[3] != delim)
                            die("%s row %ld col %d: bad decimal", def.name.c_str(), (long)r, k);
                        v = v * 100 + (unsigned)(p[1] - '0') * 10 + (unsigned)(p[2] - '0');
                        if ((p - d0 > 1 && *d0 == '0') || (neg && v == 0)) exc[c].push_back({k, r, string(fs, p + 3)});
                        pc.i64[r] = neg ? (int64_t)(0 - v) : (int64_t)v;
                        p += 4;
                        break;
                    }
                    case DATE: {
                        if (p[4] != '-' || p[7] != '-' || p[10] != delim) die("%s row %ld col %d: bad date", def.name.c_str(), (long)r, k);
                        int y = (p[0] - '0') * 1000 + (p[1] - '0') * 100 + (p[2] - '0') * 10 + (p[3] - '0');
                        unsigned mo = (unsigned)((p[5] - '0') * 10 + (p[6] - '0')), d = (unsigned)((p[8] - '0') * 10 + (p[9] - '0'));
                        pc.i32[r] = adb::days_from_civil(y, mo, d);
                        p += 11;
                        break;
                    }
                    case CHAR1: {
                        if (p[1] != delim) die("%s row %ld col %d: CHAR(1) value is not exactly one byte", def.name.c_str(), (long)r, k);
                        pc.c1[r] = (uint8_t)*p; p += 2;
                        break;
                    }
                    case STR: {
                        const char* q = find_ch(p, fend, delim);
                        size_t len = (size_t)(q - p);
                        if (len > 0xffff) die("%s row %ld col %d: string too long", def.name.c_str(), (long)r, k);
                        pc.s[r] = ((uint64_t)(p - base) << 16) | len;
                        p = q + 1;
                        break;
                    }
                }
            }
            if (p[-1] != '\n') die("%s row %ld: too many fields", def.name.c_str(), (long)r);
            r++;
        }
        if (r != cnt[c + 1]) die("%s: row count mismatch in chunk", def.name.c_str());
    });
    for (auto& v : exc) for (auto& x : v) P->exc.push_back(move(x));
    phase("  (parsed)");
    return P;
}

// ------------------------------------------------------------------------------------------------
// column writers
// ------------------------------------------------------------------------------------------------
struct IntInfo { int64_t mn = 0, mx = 0; int width = 1; bool sorted = true, strict = true; int64_t ndv = -1; };

static int width_for(int64_t mn, int64_t mx) {
    if (mn >= INT8_MIN && mx <= INT8_MAX) return 1;
    if (mn >= INT16_MIN && mx <= INT16_MAX) return 2;
    if (mn >= INT32_MIN && mx <= INT32_MAX) return 4;
    return 8;
}

template <class W, class S>
static void gather_block(W* dst, const S* src, const uint32_t* perm, int64_t s, int64_t e, int64_t* zone, uint8_t& so, uint8_t& st, int64_t* keep) {
    int64_t mn = INT64_MAX, mx = INT64_MIN; bool sorted = true, strict = true;
    int64_t prev = perm ? (int64_t)src[perm[s]] : (int64_t)src[s];
    for (int64_t i = s; i < e; i++) {
        int64_t v = perm ? (int64_t)src[perm[i]] : (int64_t)src[i];
        dst[i] = (W)v;
        if (keep) keep[i] = v;
        mn = v < mn ? v : mn; mx = v > mx ? v : mx;
        sorted &= v >= prev; strict &= (i == s) | (v > prev);
        prev = v;
    }
    zone[0] = mn; zone[1] = mx; so = sorted; st = strict;
}

// Writes an integer-like column (ints, decimals as cents, dates as days, rowids, offsets) in final row order:
// final[i] = src[perm ? perm[i] : i].
template <class S>
static IntInfo write_int(const string& table, const string& name, const string& kind, const string& sql, const S* src,
                         const uint32_t* perm, int64_t n, const string& extra, int force_width = 0, int64_t* keep = nullptr) {
    IntInfo I;
    int64_t np = nparts(n);
    vector<int64_t> pmn(np, INT64_MAX), pmx(np, INT64_MIN);
    par(np, [&](int64_t p) {
        int64_t b = n * p / np, e = n * (p + 1) / np; int64_t mn = INT64_MAX, mx = INT64_MIN;
        for (int64_t i = b; i < e; i++) { int64_t v = src[i]; mn = v < mn ? v : mn; mx = v > mx ? v : mx; }
        pmn[p] = mn; pmx[p] = mx;
    });
    if (n) { I.mn = *min_element(pmn.begin(), pmn.end()); I.mx = *max_element(pmx.begin(), pmx.end()); }
    I.width = force_width ? force_width : width_for(I.mn, I.mx);
    if (width_for(I.mn, I.mx) > I.width) die("%s.%s does not fit forced width", table.c_str(), name.c_str());
    int w = I.width;
    int64_t nb = (n + BLOCK - 1) / BLOCK;
    auto vb = make_shared<Buf<uint8_t>>((size_t)n * w);
    auto zb = make_shared<Buf<int64_t>>((size_t)2 * nb);
    vector<uint8_t> bso(nb), bst(nb);
    par(nb, [&](int64_t b) {
        int64_t s = b * BLOCK, e = min(n, s + BLOCK);
        switch (w) {
            case 1: gather_block((int8_t*)vb->p, src, perm, s, e, zb->p + 2 * b, bso[b], bst[b], keep); break;
            case 2: gather_block((int16_t*)vb->p, src, perm, s, e, zb->p + 2 * b, bso[b], bst[b], keep); break;
            case 4: gather_block((int32_t*)vb->p, src, perm, s, e, zb->p + 2 * b, bso[b], bst[b], keep); break;
            default: gather_block((int64_t*)vb->p, src, perm, s, e, zb->p + 2 * b, bso[b], bst[b], keep); break;
        }
    });
    auto at = [&](int64_t i) -> int64_t {
        switch (w) { case 1: return ((int8_t*)vb->p)[i]; case 2: return ((int16_t*)vb->p)[i]; case 4: return ((int32_t*)vb->p)[i]; default: return ((int64_t*)vb->p)[i]; }
    };
    for (int64_t b = 0; b < nb; b++) {
        I.sorted &= bso[b]; I.strict &= bst[b];
        if (b) { int64_t l = at(b * BLOCK - 1), f = at(b * BLOCK); I.sorted &= l <= f; I.strict &= l < f; }
    }
    // exact distinct count when cheap
    if (n == 0) I.ndv = 0;
    else if (I.strict) I.ndv = n;
    else if (I.sorted) {
        vector<int64_t> pc(nb, 0);
        par(nb, [&](int64_t b) { int64_t s = b * BLOCK, e = min(n, s + BLOCK), c = 0; for (int64_t i = max<int64_t>(s, 1); i < e; i++) c += at(i) != at(i - 1); pc[b] = c; });
        I.ndv = 1; for (auto c : pc) I.ndv += c;
    } else if ((uint64_t)(I.mx - I.mn) < (1ull << 27)) {
        uint64_t range = (uint64_t)(I.mx - I.mn) + 1;
        Buf<uint64_t> bm((range + 63) / 64);
        par(nb, [&](int64_t b) {
            int64_t s = b * BLOCK, e = min(n, s + BLOCK);
            for (int64_t i = s; i < e; i++) {
                uint64_t x = (uint64_t)(at(i) - I.mn); uint64_t m = 1ull << (x & 63);
                if (!(__atomic_load_n(&bm[x >> 6], __ATOMIC_RELAXED) & m)) __atomic_fetch_or(&bm[x >> 6], m, __ATOMIC_RELAXED);
            }
        });
        int64_t words = (int64_t)bm.n, npp = nparts(words, 1 << 14);
        vector<int64_t> pc(npp, 0);
        par(npp, [&](int64_t p) { int64_t s = words * p / npp, e = words * (p + 1) / npp, c = 0; for (int64_t i = s; i < e; i++) c += __builtin_popcountll(bm[i]); pc[p] = c; });
        I.ndv = 0; for (auto c : pc) I.ndv += c;
    }
    string rel = table + "/" + name;
    add_file(rel + ".v", vb, (size_t)n * w);
    add_file(rel + ".z", zb, (size_t)16 * nb);
    string line = kind + " " + table + " " + name + " sql=" + sql + " enc=int width=" + to_string(w) + " n=" + to_string(n) +
                  " min=" + to_string(I.mn) + " max=" + to_string(I.mx) + " ndv=" + to_string(I.ndv) + " sorted=" + to_string((int)I.sorted) +
                  " strict=" + to_string((int)I.strict) + " zone=1" + extra;
    auto& tm = tmeta[table];
    (kind == "col" ? tm.cols : kind == "rowid" ? tm.rowids : tm.aux).push_back(line);
    return I;
}

static void write_char1(const string& table, const ColDef& d, const uint8_t* src, const uint32_t* perm, int64_t n) {
    int64_t nb = (n + BLOCK - 1) / BLOCK;
    auto vb = make_shared<Buf<uint8_t>>((size_t)n);
    auto zb = make_shared<Buf<int64_t>>((size_t)2 * nb);
    vector<array<uint64_t, 4>> seen(nb);
    vector<uint8_t> bso(nb);
    par(nb, [&](int64_t b) {
        int64_t s = b * BLOCK, e = min(n, s + BLOCK); int mn = 256, mx = -1; bool so = true; int prev = 0;
        array<uint64_t, 4> sn{0, 0, 0, 0};
        for (int64_t i = s; i < e; i++) {
            uint8_t v = perm ? src[perm[i]] : src[i]; vb->p[i] = v;
            mn = min<int>(mn, v); mx = max<int>(mx, v); sn[v >> 6] |= 1ull << (v & 63);
            if (i > s) so &= v >= prev;
            prev = v;
        }
        zb->p[2 * b] = mn; zb->p[2 * b + 1] = mx; seen[b] = sn; bso[b] = so;
    });
    array<uint64_t, 4> all{0, 0, 0, 0}; int64_t mn = 0, mx = 0; bool sorted = true;
    for (int64_t b = 0; b < nb; b++) {
        for (int k = 0; k < 4; k++) all[k] |= seen[b][k];
        mn = b ? min(mn, zb->p[2 * b]) : zb->p[2 * b]; mx = b ? max(mx, zb->p[2 * b + 1]) : zb->p[2 * b + 1];
        sorted &= bso[b]; if (b) sorted &= vb->p[b * BLOCK - 1] <= vb->p[b * BLOCK];
    }
    int64_t ndv = 0; for (int k = 0; k < 4; k++) ndv += __builtin_popcountll(all[k]);
    string rel = table + "/" + d.name;
    add_file(rel + ".v", vb, (size_t)n);
    add_file(rel + ".z", zb, (size_t)16 * nb);
    tmeta[table].cols.push_back("col " + table + " " + d.name + " sql=CHAR decl=1 enc=char1 width=1 n=" + to_string(n) + " min=" + to_string(mn) +
                                " max=" + to_string(mx) + " ndv=" + to_string(ndv) + " minlen=1 maxlen=1 sorted=" + to_string((int)sorted) + " zone=1");
}

// --- string hashing / set ---
static inline uint64_t hash_bytes(const char* p, size_t n) {
    uint64_t h = 0x9E3779B97F4A7C15ull ^ (n * 0xff51afd7ed558ccdull);
    while (n >= 8) { uint64_t w; memcpy(&w, p, 8); h = (h ^ w) * 0x9FB21C651E98DF25ull; h ^= h >> 29; p += 8; n -= 8; }
    if (n) { uint64_t w = 0; memcpy(&w, p, n); h = (h ^ w) * 0x9FB21C651E98DF25ull; h ^= h >> 29; }
    h ^= h >> 32; h *= 0xD6E8FEB86659FD93ull; h ^= h >> 32;
    return h;
}
struct SSet {
    struct E { const char* p; uint32_t len; uint64_t h; };
    vector<uint32_t> slot; vector<E> ent; uint64_t mask;
    explicit SSet(int lg = 10) { slot.assign((size_t)1 << lg, 0); mask = (1ull << lg) - 1; }
    void grow() {
        vector<uint32_t> ns(slot.size() * 2, 0); uint64_t nm = ns.size() - 1;
        for (uint32_t i = 0; i < ent.size(); i++) { uint64_t j = ent[i].h & nm; while (ns[j]) j = (j + 1) & nm; ns[j] = i + 1; }
        slot.swap(ns); mask = nm;
    }
    uint32_t insert(const char* p, uint32_t len, uint64_t h) {
        uint64_t j = h & mask;
        while (uint32_t s = slot[j]) { const E& e = ent[s - 1]; if (e.h == h && e.len == len && memcmp(e.p, p, len) == 0) return s - 1; j = (j + 1) & mask; }
        ent.push_back({p, len, h}); slot[j] = (uint32_t)ent.size();
        if (ent.size() * 2 > slot.size()) grow();
        return (uint32_t)ent.size() - 1;
    }
};

static void write_str(const string& table, const ColDef& d, Parsed& P, const uint64_t* sref, const uint32_t* perm, int64_t n) {
    const char* base = P.base;
    string rel = table + "/" + d.name;
    auto& tm = tmeta[table];
    // length range
    int64_t np = nparts(n);
    vector<int64_t> pmn(np, INT64_MAX), pmx(np, -1);
    par(np, [&](int64_t p) {
        int64_t b = n * p / np, e = n * (p + 1) / np; int64_t mn = INT64_MAX, mx = -1;
        for (int64_t i = b; i < e; i++) { int64_t l = (int64_t)(sref[i] & 0xffff); mn = min(mn, l); mx = max(mx, l); }
        pmn[p] = mn; pmx[p] = mx;
    });
    int64_t minlen = n ? *min_element(pmn.begin(), pmn.end()) : 0, maxlen = n ? *max_element(pmx.begin(), pmx.end()) : 0;
    string lens = " decl=" + to_string(d.decl) + " minlen=" + to_string(minlen) + " maxlen=" + to_string(maxlen);

    // ---- dictionary detection (parse order), local ids per row ----
    bool dict = n >= 2;
    // cheap pre-check on a deterministic sample (evenly spaced rows): clearly high-cardinality columns skip the
    // full dictionary pass. Only affects the choice of encoding, never correctness.
    if (dict && n > 2 * 65536) {
        SSet smp(12); int64_t step = n / 65536, taken = 0;
        for (int64_t i = 0; i < n && taken < 65536; i += step, taken++) {
            const char* sp = base + (sref[i] >> 16); uint32_t l = (uint32_t)(sref[i] & 0xffff);
            smp.insert(sp, l, hash_bytes(sp, l));
            if (smp.ent.size() > 32768) { dict = false; break; }
        }
    }
    Buf<uint16_t> lid;
    vector<unique_ptr<SSet>> loc(np);
    if (dict) {
        lid.alloc(n);
        atomic<bool> over{false};
        par(np, [&](int64_t p) {
            auto s = make_unique<SSet>(8);
            int64_t b = n * p / np, e = n * (p + 1) / np;
            for (int64_t i = b; i < e; i++) {
                if ((i & 1023) == 0 && over.load(memory_order_relaxed)) break;
                const char* sp = base + (sref[i] >> 16); uint32_t l = (uint32_t)(sref[i] & 0xffff);
                uint32_t id = s->insert(sp, l, hash_bytes(sp, l));
                if (id >= DICT_LIMIT) { over = true; break; }
                lid[i] = (uint16_t)id;
            }
            loc[p] = move(s);
        });
        if (over) dict = false;
    }
    vector<vector<uint16_t>> remap;
    SSet G(10);
    vector<uint32_t> code_of;
    if (dict) {
        for (auto& s : loc) {
            for (auto& e : s->ent) { G.insert(e.p, e.len, e.h); if (G.ent.size() > DICT_LIMIT) break; }
            if (G.ent.size() > DICT_LIMIT) break;
        }
        if (G.ent.size() > DICT_LIMIT || (int64_t)G.ent.size() * 2 > n) dict = false;
    }
    if (dict) {
        uint32_t k = (uint32_t)G.ent.size();
        vector<uint32_t> ord(k); for (uint32_t i = 0; i < k; i++) ord[i] = i;
        sort(ord.begin(), ord.end(), [&](uint32_t a, uint32_t b) {
            return string_view(G.ent[a].p, G.ent[a].len) < string_view(G.ent[b].p, G.ent[b].len);
        });
        code_of.assign(k, 0); for (uint32_t c = 0; c < k; c++) code_of[ord[c]] = c;
        remap.resize(np);
        for (int64_t p = 0; p < np; p++) {
            remap[p].resize(loc[p]->ent.size());
            for (size_t i = 0; i < loc[p]->ent.size(); i++) { auto& e = loc[p]->ent[i]; remap[p][i] = (uint16_t)code_of[G.insert(e.p, e.len, e.h)]; }
        }
        // local id -> global code, in place (parse order)
        par(np, [&](int64_t p) { int64_t b = n * p / np, e = n * (p + 1) / np; auto& rm = remap[p]; for (int64_t i = b; i < e; i++) lid[i] = rm[lid[i]]; });
        int w = k <= 256 ? 1 : 2;
        int64_t nb = (n + BLOCK - 1) / BLOCK;
        auto vb = make_shared<Buf<uint8_t>>((size_t)n * w);
        auto zb = make_shared<Buf<int64_t>>((size_t)2 * nb);
        vector<uint8_t> bso(nb);
        par(nb, [&](int64_t b) {
            int64_t s = b * BLOCK, e = min(n, s + BLOCK); int64_t mn = INT64_MAX, mx = -1; bool so = true; uint32_t prev = 0;
            for (int64_t i = s; i < e; i++) {
                uint32_t c = lid[perm ? perm[i] : i];
                if (w == 1) vb->p[i] = (uint8_t)c; else ((uint16_t*)vb->p)[i] = (uint16_t)c;
                mn = min<int64_t>(mn, c); mx = max<int64_t>(mx, c); if (i > s) so &= c >= prev; prev = c;
            }
            zb->p[2 * b] = mn; zb->p[2 * b + 1] = mx; bso[b] = so;
        });
        bool sorted = true;
        auto at = [&](int64_t i) -> uint32_t { return w == 1 ? vb->p[i] : ((uint16_t*)vb->p)[i]; };
        int64_t mn = INT64_MAX, mx = -1;
        for (int64_t b = 0; b < nb; b++) { sorted &= bso[b]; if (b) sorted &= at(b * BLOCK - 1) <= at(b * BLOCK); mn = min(mn, zb->p[2 * b]); mx = max(mx, zb->p[2 * b + 1]); }
        // dictionary file: u32 count, u32 off[count+1], bytes
        size_t tot = 0; for (uint32_t c = 0; c < k; c++) tot += G.ent[ord[c]].len;
        auto dv = make_shared<vector<char>>(4 * (size_t)(k + 2) + tot);
        uint32_t* hdr = (uint32_t*)dv->data(); hdr[0] = k;
        char* bytes = dv->data() + 4 * (size_t)(k + 2); uint32_t off = 0;
        for (uint32_t c = 0; c < k; c++) { hdr[1 + c] = off; memcpy(bytes + off, G.ent[ord[c]].p, G.ent[ord[c]].len); off += G.ent[ord[c]].len; }
        hdr[1 + k] = off;
        add_file(rel + ".v", vb, (size_t)n * w);
        add_file(rel + ".z", zb, (size_t)16 * nb);
        add_file_vec(rel + ".d", dv);
        tm.cols.push_back("col " + table + " " + d.name + " sql=" + d.sql + " enc=dict width=" + to_string(w) + " n=" + to_string(n) +
                          " min=" + to_string(n ? mn : 0) + " max=" + to_string(n ? mx : 0) + " ndv=" + to_string(k) + lens +
                          " sorted=" + to_string((int)sorted) + " zone=1");
        return;
    }
    lid.release();
    if (n > 0 && minlen == maxlen) {   // fixed length strings
        int64_t L = minlen;
        auto vb = make_shared<Buf<char>>((size_t)(n * L));
        par(nparts(n), [&](int64_t p) {
            int64_t pp = nparts(n), b = n * p / pp, e = n * (p + 1) / pp;
            for (int64_t i = b; i < e; i++) { uint64_t r = sref[perm ? perm[i] : i]; memcpy(vb->p + i * L, base + (r >> 16), (size_t)L); }
        });
        add_file(rel + ".v", vb, (size_t)(n * L));
        tm.cols.push_back("col " + table + " " + d.name + " sql=" + d.sql + " enc=fixstr width=" + to_string(L) + " n=" + to_string(n) + lens + " zone=0");
        return;
    }
    // variable-length strings: offsets + bytes, in final order
    vector<uint64_t> ps(np + 1, 0);
    par(np, [&](int64_t p) {
        int64_t b = n * p / np, e = n * (p + 1) / np; uint64_t s = 0;
        for (int64_t i = b; i < e; i++) s += sref[perm ? perm[i] : i] & 0xffff;
        ps[p + 1] = s;
    });
    for (int64_t p = 0; p < np; p++) ps[p + 1] += ps[p];
    uint64_t total = ps[np];
    int ow = total <= 0xffffffffull ? 4 : 8;
    auto ob = make_shared<Buf<uint8_t>>((size_t)(n + 1) * ow);
    auto bb = make_shared<Buf<char>>((size_t)total);
    par(np, [&](int64_t p) {
        int64_t b = n * p / np, e = n * (p + 1) / np; uint64_t o = ps[p];
        for (int64_t i = b; i < e; i++) {
            uint64_t r = sref[perm ? perm[i] : i]; uint32_t l = (uint32_t)(r & 0xffff);
            if (ow == 4) ((uint32_t*)ob->p)[i] = (uint32_t)o; else ((uint64_t*)ob->p)[i] = o;
            memcpy(bb->p + o, base + (r >> 16), l); o += l;
        }
    });
    if (ow == 4) ((uint32_t*)ob->p)[n] = (uint32_t)total; else ((uint64_t*)ob->p)[n] = total;
    add_file(rel + ".o", ob, (size_t)(n + 1) * ow);
    add_file(rel + ".v", bb, (size_t)total);
    tm.cols.push_back("col " + table + " " + d.name + " sql=" + d.sql + " enc=str width=" + to_string(ow) + " n=" + to_string(n) +
                      " bytes=" + to_string(total) + lens + " zone=0");
}

// Writes all SQL columns of P in final order given by perm. keep: optional final int64 copies by column name.
static void write_sql_columns(Parsed& P, const uint32_t* perm, map<string, Buf<int64_t>*> keep = {}) {
    const TableDef& def = tdef(P.name);
    int64_t n = P.n;
    for (size_t k = 0; k < def.cols.size(); k++) {
        const ColDef& d = def.cols[k];
        PCol& pc = P.cols[k];
        int64_t* kp = keep.count(d.name) ? keep[d.name]->p : nullptr;
        bool canon = true; for (auto& x : P.exc) if (x.col == (int)k) { canon = false; break; }
        string cs = canon ? "" : " canonical=0";
        switch (d.t) {
            case INT32: write_int(P.name, d.name, "col", d.sql, pc.i32.p, perm, n, cs, 0, kp); pc.i32.release(); break;
            case INT64: write_int(P.name, d.name, "col", d.sql, pc.i64.p, perm, n, cs, 0, kp); pc.i64.release(); break;
            case DEC: write_int(P.name, d.name, "col", d.sql, pc.i64.p, perm, n, " scale=2" + cs, 0, kp); pc.i64.release(); break;
            case DATE: write_int(P.name, d.name, "col", d.sql, pc.i32.p, perm, n, cs, 0, kp); pc.i32.release(); break;
            case CHAR1: write_char1(P.name, d, pc.c1.p, perm, n); pc.c1.release(); break;
            case STR: write_str(P.name, d, P, pc.s.p, perm, n); pc.s.release(); break;
        }
        if (VERBOSE && n > 1000000) phase(("    col " + d.name).c_str());
    }
    // exceptions (non-canonical numeric spellings): remap source rows to final rows
    if (!P.exc.empty()) {
        Buf<uint32_t> inv(n);
        if (perm) par(nparts(n), [&](int64_t p) { int64_t pp = nparts(n), b = n * p / pp, e = n * (p + 1) / pp; for (int64_t i = b; i < e; i++) inv[perm[i]] = (uint32_t)i; });
        auto v = make_shared<vector<char>>();
        for (auto& x : P.exc) {
            string l = def.cols[x.col].name + " " + to_string(perm ? (int64_t)inv[x.row] : x.row) + " " + x.text + "\n";
            v->insert(v->end(), l.begin(), l.end());
        }
        add_file_vec(P.name + "/exceptions.txt", v);
        tmeta[P.name].exc = "exceptions " + P.name + " " + P.name + "/exceptions.txt";
    }
    fact(P.name, "exceptions", (int64_t)P.exc.size());
}

// ------------------------------------------------------------------------------------------------
// primary-key index (key -> final row) used to resolve foreign keys while loading
// ------------------------------------------------------------------------------------------------
struct PkIndex {
    int64_t n = 0, base = 0; bool dense = false, unique = true;
    Buf<int32_t> direct; int64_t dmin = 0; uint64_t drange = 0;
    vector<pair<int64_t, int32_t>> sorted;
    int32_t lookup(int64_t k) const {
        if (dense) { uint64_t d = (uint64_t)(k - base); return d < (uint64_t)n ? (int32_t)d : -1; }
        if (direct.p) { uint64_t d = (uint64_t)(k - dmin); return d < drange ? direct[d] : -1; }
        auto it = lower_bound(sorted.begin(), sorted.end(), make_pair(k, INT32_MIN));
        return (it != sorted.end() && it->first == k) ? it->second : -1;
    }
};
// key: final-order key values (final row i has key[i])
static void build_index(PkIndex& X, const int64_t* key, int64_t n, bool strict_sorted) {
    X.n = n;
    if (n == 0) { X.dense = true; return; }
    if (strict_sorted && key[n - 1] - key[0] == n - 1) { X.dense = true; X.base = key[0]; return; }
    int64_t mn = INT64_MAX, mx = INT64_MIN;
    for (int64_t i = 0; i < n; i++) { mn = min(mn, key[i]); mx = max(mx, key[i]); }
    uint64_t range = (uint64_t)(mx - mn) + 1;
    if (range <= (uint64_t)n * 8 + (1u << 20)) {
        X.direct.alloc(range); X.dmin = mn; X.drange = range;
        memset(X.direct.p, 0xff, range * sizeof(int32_t));
        atomic<bool> dup{false};
        par(nparts(n), [&](int64_t p) {
            int64_t pp = nparts(n), b = n * p / pp, e = n * (p + 1) / pp;
            for (int64_t i = b; i < e; i++) {
                int32_t expect = -1;
                if (!__atomic_compare_exchange_n(&X.direct[(uint64_t)(key[i] - mn)], &expect, (int32_t)i, false, __ATOMIC_RELAXED, __ATOMIC_RELAXED)) dup = true;
            }
        });
        X.unique = !dup;
        return;
    }
    X.sorted.resize(n);
    for (int64_t i = 0; i < n; i++) X.sorted[i] = {key[i], (int32_t)i};
    sort(X.sorted.begin(), X.sorted.end());
    for (int64_t i = 1; i < n; i++) if (X.sorted[i].first == X.sorted[i - 1].first) X.unique = false;
}

// ------------------------------------------------------------------------------------------------
// row orders
// ------------------------------------------------------------------------------------------------
// Permutation sorting rows by a single key (ascending). Returns empty Buf if the input is already strictly sorted.
template <class K> static Buf<uint32_t> perm_by_key(const K* key, int64_t n, bool& unique) {
    unique = true;
    Buf<uint32_t> perm;
    if (n <= 1) return perm;
    int64_t np = nparts(n);
    vector<uint8_t> ok(np);
    par(np, [&](int64_t p) { int64_t b = n * p / np, e = n * (p + 1) / np; bool o = true; for (int64_t i = max<int64_t>(b, 1); i < e; i++) o &= key[i - 1] < key[i]; ok[p] = o; });
    bool sorted = all_of(ok.begin(), ok.end(), [](uint8_t x) { return x; });
    if (sorted) return perm;
    int64_t mn = *min_element(key, key + n), mx = *max_element(key, key + n);
    perm.alloc(n);
    if ((uint64_t)(mx - mn) == (uint64_t)(n - 1)) {   // dense candidate: direct placement
        Buf<uint8_t> seen(n); atomic<bool> dup{false};
        par(np, [&](int64_t p) {
            int64_t b = n * p / np, e = n * (p + 1) / np;
            for (int64_t i = b; i < e; i++) { uint64_t d = (uint64_t)(key[i] - mn); if (__atomic_exchange_n(&seen[d], 1, __ATOMIC_RELAXED)) dup = true; perm[d] = (uint32_t)i; }
        });
        if (!dup) return perm;
    }
    vector<pair<K, uint32_t>> v(n);
    for (int64_t i = 0; i < n; i++) v[i] = {key[i], (uint32_t)i};
    // parallel chunk sort + merge
    int64_t pc = max<int64_t>(1, min<int64_t>(NT, n / 65536));
    vector<int64_t> bnd(pc + 1); for (int64_t p = 0; p <= pc; p++) bnd[p] = n * p / pc;
    par(pc, [&](int64_t p) { sort(v.begin() + bnd[p], v.begin() + bnd[p + 1]); });
    for (int64_t step = 1; step < pc; step *= 2) {
        vector<int64_t> starts; for (int64_t p = 0; p + step < pc; p += 2 * step) starts.push_back(p);
        par((int64_t)starts.size(), [&](int64_t j) {
            int64_t p = starts[j]; int64_t q = min(pc, p + 2 * step);
            inplace_merge(v.begin() + bnd[p], v.begin() + bnd[p + step], v.begin() + bnd[q]);
        });
    }
    for (int64_t i = 0; i < n; i++) { perm[i] = v[i].second; if (i && v[i].first == v[i - 1].first) unique = false; }
    return perm;
}

// Groups rows by bucket(i) in [0,R) ascending, and inside a bucket by sub(i) ascending.
// off gets R+1 entries: rows of bucket b are [off[b], off[b+1]). dup = some (bucket, sub) pair occurs twice.
template <class BF, class SF>
static Buf<uint32_t> bucket_perm(int64_t n, int64_t R, BF bucket, SF sub, Buf<int32_t>& off, bool& dup) {
    Buf<uint32_t> perm(n);
    off.alloc(R + 1);
    int64_t np = nparts(n);
    if (R * np <= (1 << 22)) {   // stable counting sort with per-part histograms
        vector<vector<uint32_t>> h(np, vector<uint32_t>(R, 0));
        par(np, [&](int64_t p) { int64_t b = n * p / np, e = n * (p + 1) / np; auto& hh = h[p]; for (int64_t i = b; i < e; i++) hh[bucket(i)]++; });
        uint32_t run = 0;
        for (int64_t b = 0; b < R; b++) { off[b] = (int32_t)run; for (int64_t p = 0; p < np; p++) { uint32_t c = h[p][b]; h[p][b] = run; run += c; } }
        off[R] = (int32_t)run;
        par(np, [&](int64_t p) { int64_t b = n * p / np, e = n * (p + 1) / np; auto& hh = h[p]; for (int64_t i = b; i < e; i++) perm[hh[bucket(i)]++] = (uint32_t)i; });
    } else {                     // atomic counting sort (unstable inside buckets; fixed by the sub-sort below)
        Buf<uint32_t> cnt(R);
        par(np, [&](int64_t p) { int64_t b = n * p / np, e = n * (p + 1) / np; for (int64_t i = b; i < e; i++) __atomic_fetch_add(&cnt[bucket(i)], 1u, __ATOMIC_RELAXED); });
        uint32_t run = 0;
        for (int64_t b = 0; b < R; b++) { off[b] = (int32_t)run; uint32_t c = cnt[b]; cnt[b] = run; run += c; }
        off[R] = (int32_t)run;
        par(np, [&](int64_t p) { int64_t b = n * p / np, e = n * (p + 1) / np; for (int64_t i = b; i < e; i++) perm[__atomic_fetch_add(&cnt[bucket(i)], 1u, __ATOMIC_RELAXED)] = (uint32_t)i; });
    }
    atomic<bool> d{false};
    int64_t nbt = max<int64_t>(1, min<int64_t>(R, (int64_t)NT * 16));
    par(nbt, [&](int64_t t) {
        int64_t b0 = R * t / nbt, b1 = R * (t + 1) / nbt; bool dd = false;
        for (int64_t b = b0; b < b1; b++) {
            uint32_t* s = perm.p + off[b]; uint32_t* e = perm.p + off[b + 1];
            if (e - s < 2) continue;
            bool ok = true;
            for (uint32_t* q = s + 1; q < e; q++) if (!(sub(q[-1]) < sub(q[0]) || (sub(q[-1]) == sub(q[0]) && q[-1] < q[0]))) { ok = false; break; }
            if (!ok) sort(s, e, [&](uint32_t a, uint32_t c) { auto x = sub(a), y = sub(c); return x < y || (x == y && a < c); });
            for (uint32_t* q = s + 1; q < e; q++) dd |= sub(q[-1]) == sub(q[0]);
        }
        if (dd) d = true;
    });
    dup = d;
    return perm;
}

// rowid column: final row i -> idx.lookup(key[perm[i]]). Returns true if every key resolved.
template <class K>
static bool write_rowid(const string& table, const string& name, const string& ref, const string& fkcols, const K* key,
                        const uint32_t* perm, int64_t n, const PkIndex& idx, Buf<int32_t>* keep = nullptr) {
    Buf<int32_t> tmp; Buf<int32_t>& r = keep ? *keep : tmp;
    r.alloc(n);
    atomic<bool> bad{false};
    par(nparts(n), [&](int64_t p) {
        int64_t pp = nparts(n), b = n * p / pp, e = n * (p + 1) / pp; bool bb = false;
        for (int64_t i = b; i < e; i++) { int32_t x = idx.lookup((int64_t)key[perm ? perm[i] : i]); r[i] = x; bb |= x < 0; }
        if (bb) bad = true;
    });
    write_int(table, name, "rowid", "ROWID", r.p, nullptr, n, " ref=" + ref + " fk=" + fkcols, 4);
    fact(table, "fk_valid." + fkcols, (int64_t)!bad);
    fact(table, "fk_rowid." + fkcols, name);
    return !bad;
}

// ------------------------------------------------------------------------------------------------
// tables
// ------------------------------------------------------------------------------------------------
static string CSV;
static map<string, PkIndex> IDX;

static void mkdir_or_die(const string& p) { if (mkdir(p.c_str(), 0755) != 0 && errno != EEXIST) die("mkdir %s: %s", p.c_str(), strerror(errno)); }

static void begin_table(const string& t, int64_t n) {
    torder.push_back(t); tmeta[t].rows = n; mkdir_or_die(STORE + "/" + t);
}

// region, nation, supplier, customer, part: sorted by the primary key
static void load_pk_table(const string& t, const string& pk, const vector<tuple<string, string, string>>& fks /* col, ref table, rowid name */) {
    auto P = parse_table(CSV, tdef(t));
    int64_t n = P->n;
    begin_table(t, n);
    PCol& kc = P->col(pk);
    bool unique = true;
    Buf<uint32_t> perm = kc.t == INT32 ? perm_by_key(kc.i32.p, n, unique) : perm_by_key(kc.i64.p, n, unique);
    const uint32_t* pp = perm.p;
    // foreign keys -> rowid columns (before columns are released)
    for (auto& [c, ref, rn] : fks) {
        PCol& fc = P->col(c);
        if (fc.t == INT32) write_rowid(t, rn, ref, c, fc.i32.p, pp, n, IDX[ref]);
        else write_rowid(t, rn, ref, c, fc.i64.p, pp, n, IDX[ref]);
    }
    Buf<int64_t> fk(n);
    write_sql_columns(*P, pp, {{pk, &fk}});
    PkIndex& X = IDX[t];
    build_index(X, fk.p, n, unique);
    X.unique = X.unique && unique;
    fact(t, "order", pk);
    fact(t, "order_created", (int64_t)(pp != nullptr));
    fact(t, "pk", pk);
    fact(t, "pk_unique", (int64_t)X.unique);
    fact(t, "pk_dense", (int64_t)X.dense);
    if (X.dense) fact(t, "pk_base", X.base);
    flush_files();
}

static Buf<int64_t> ps_suppkey_final;     // partsupp final ps_suppkey
static Buf<int32_t> ps_off;               // part row -> partsupp rows
static int64_t n_part = 0;
static Buf<int32_t> o_date_final;         // orders final o_orderdate
static Buf<int32_t> li_off;               // orders row -> lineitem rows

static void load_partsupp() {
    const string t = "partsupp";
    auto P = parse_table(CSV, tdef(t));
    int64_t n = P->n;
    begin_table(t, n);
    const PkIndex& PI = IDX["part"];
    n_part = PI.n;
    const int64_t* pk = P->col("ps_partkey").i64.p;
    const int64_t* sk = P->col("ps_suppkey").i64.p;
    // bucket = part row (unresolvable keys go to an extra last bucket)
    Buf<int32_t> prow(n);
    par(nparts(n), [&](int64_t p) { int64_t pp = nparts(n), b = n * p / pp, e = n * (p + 1) / pp; for (int64_t i = b; i < e; i++) { int32_t r = PI.lookup(pk[i]); prow[i] = r < 0 ? (int32_t)n_part : r; } });
    bool dup = false;
    Buf<int32_t> off;
    Buf<uint32_t> perm = bucket_perm(n, n_part + 1, [&](int64_t i) { return prow[i]; }, [&](uint32_t i) { return sk[i]; }, off, dup);
    bool pvalid = off[n_part + 1] == off[n_part];
    write_rowid(t, "ps_partkey_row", "part", "ps_partkey", pk, perm.p, n, PI);
    write_rowid(t, "ps_suppkey_row", "supplier", "ps_suppkey", sk, perm.p, n, IDX["supplier"]);
    ps_suppkey_final.alloc(n);
    write_sql_columns(*P, perm.p, {{"ps_suppkey", &ps_suppkey_final}});
    fact(t, "order", "ps_partkey_row,ps_suppkey");
    fact(t, "order_created", 1);
    fact(t, "pk", "ps_partkey,ps_suppkey");
    fact(t, "pk_unique", (int64_t)!dup);   // (part row, suppkey) unique <=> (partkey, suppkey) unique
    fact(t, "pk_dense", 0);
    // part row -> partsupp range (CSR); only meaningful if every ps_partkey resolved
    ps_off = move(off);
    write_int("part", "ps_offsets", "aux", "OFFSETS", ps_off.p, nullptr, n_part + 1, " ref=partsupp", 4);
    fact("part", "ps_offsets", (int64_t)pvalid);
    flush_files();
}

static void load_orders() {
    const string t = "orders";
    auto P = parse_table(CSV, tdef(t));
    int64_t n = P->n;
    begin_table(t, n);
    const int32_t* od = P->col("o_orderdate").i32.p;
    const int64_t* ok = P->col("o_orderkey").i64.p;
    int32_t dmin = n ? *min_element(od, od + n) : 0, dmax = n ? *max_element(od, od + n) : 0;
    bool dup = false;
    Buf<int32_t> off;
    Buf<uint32_t> perm = bucket_perm(n, (int64_t)dmax - dmin + 1, [&](int64_t i) { return od[i] - dmin; }, [&](uint32_t i) { return ok[i]; }, off, dup);
    off.release();
    write_rowid(t, "o_custkey_row", "customer", "o_custkey", P->col("o_custkey").i64.p, perm.p, n, IDX["customer"]);
    Buf<int64_t> okf(n), odf(n);
    write_sql_columns(*P, perm.p, {{"o_orderkey", &okf}, {"o_orderdate", &odf}});
    o_date_final.alloc(n);
    for (int64_t i = 0; i < n; i++) o_date_final[i] = (int32_t)odf[i];
    PkIndex& X = IDX[t];
    build_index(X, okf.p, n, false);
    fact(t, "order", "o_orderdate,o_orderkey");
    fact(t, "order_created", 1);
    fact(t, "pk", "o_orderkey");
    fact(t, "pk_unique", (int64_t)(X.unique && !dup));
    fact(t, "pk_dense", (int64_t)X.dense);
    if (X.dense) fact(t, "pk_base", X.base);
    flush_files();
}

static void load_lineitem() {
    const string t = "lineitem";
    auto P = parse_table(CSV, tdef(t));
    int64_t n = P->n;
    begin_table(t, n);
    const PkIndex& OI = IDX["orders"];
    int64_t no = OI.n;
    const int64_t* lok = P->col("l_orderkey").i64.p;
    const int64_t* lln = P->col("l_linenumber").i64.p;
    Buf<int32_t> orow(n);
    par(nparts(n), [&](int64_t p) { int64_t pp = nparts(n), b = n * p / pp, e = n * (p + 1) / pp; for (int64_t i = b; i < e; i++) { int32_t r = OI.lookup(lok[i]); orow[i] = r < 0 ? (int32_t)no : r; } });
    bool dup = false;
    Buf<int32_t> off;
    Buf<uint32_t> perm = bucket_perm(n, no + 1, [&](int64_t i) { return orow[i]; }, [&](uint32_t i) { return lln[i]; }, off, dup);
    orow.release();
    phase("  (lineitem permutation)");
    bool ovalid = off[no + 1] == off[no];
    Buf<int32_t> orf;
    write_rowid(t, "l_orderkey_row", "orders", "l_orderkey", lok, perm.p, n, OI, &orf);
    Buf<int32_t> prf;
    const int64_t* lpk = P->col("l_partkey").i64.p;
    const int64_t* lsk = P->col("l_suppkey").i64.p;
    write_rowid(t, "l_partkey_row", "part", "l_partkey", lpk, perm.p, n, IDX["part"], &prf);
    write_rowid(t, "l_suppkey_row", "supplier", "l_suppkey", lsk, perm.p, n, IDX["supplier"]);
    // (l_partkey, l_suppkey) -> partsupp row via part CSR
    {
        Buf<int32_t> r(n);
        atomic<bool> bad{false};
        par(nparts(n), [&](int64_t p) {
            int64_t pp = nparts(n), b = n * p / pp, e = n * (p + 1) / pp; bool bb = false;
            for (int64_t i = b; i < e; i++) {
                int32_t pr = prf[i]; int32_t res = -1;
                if (pr >= 0 && pr < n_part) {
                    int64_t s = lsk[perm[i]]; int32_t lo = ps_off[pr], hi = ps_off[pr + 1];
                    while (lo < hi) { int32_t m = lo + (hi - lo) / 2; if (ps_suppkey_final[m] < s) lo = m + 1; else hi = m; }
                    if (lo < ps_off[pr + 1] && ps_suppkey_final[lo] == s) res = lo;
                }
                r[i] = res; bb |= res < 0;
            }
            if (bb) bad = true;
        });
        write_int(t, "l_partsupp_row", "rowid", "ROWID", r.p, nullptr, n, " ref=partsupp fk=l_partkey,l_suppkey", 4);
        fact(t, "fk_valid.l_partkey,l_suppkey", (int64_t)!bad);
        fact(t, "fk_rowid.l_partkey,l_suppkey", "l_partsupp_row");
    }
    phase("  (lineitem rowids)");
    // date spreads relative to the order date (only if every lineitem has its order)
    Buf<int64_t> sd(n), cd(n), rd(n);
    write_sql_columns(*P, perm.p, {{"l_shipdate", &sd}, {"l_commitdate", &cd}, {"l_receiptdate", &rd}});
    if (ovalid && n) {
        int64_t np = nparts(n);
        vector<array<int64_t, 8>> part(np);
        par(np, [&](int64_t p) {
            int64_t b = n * p / np, e = n * (p + 1) / np;
            array<int64_t, 8> a{INT64_MAX, INT64_MIN, INT64_MAX, INT64_MIN, INT64_MAX, INT64_MIN, INT64_MAX, INT64_MIN};
            for (int64_t i = b; i < e; i++) {
                int64_t o = o_date_final[orf[i]];
                int64_t x = sd[i] - o, y = cd[i] - o, z = rd[i] - o, w = rd[i] - sd[i];
                a[0] = min(a[0], x); a[1] = max(a[1], x); a[2] = min(a[2], y); a[3] = max(a[3], y);
                a[4] = min(a[4], z); a[5] = max(a[5], z); a[6] = min(a[6], w); a[7] = max(a[7], w);
            }
            part[p] = a;
        });
        array<int64_t, 8> a{INT64_MAX, INT64_MIN, INT64_MAX, INT64_MIN, INT64_MAX, INT64_MIN, INT64_MAX, INT64_MIN};
        for (auto& q : part) for (int k = 0; k < 8; k += 2) { a[k] = min(a[k], q[k]); a[k + 1] = max(a[k + 1], q[k + 1]); }
        fact(t, "spread.l_shipdate-o_orderdate", to_string(a[0]) + "," + to_string(a[1]));
        fact(t, "spread.l_commitdate-o_orderdate", to_string(a[2]) + "," + to_string(a[3]));
        fact(t, "spread.l_receiptdate-o_orderdate", to_string(a[4]) + "," + to_string(a[5]));
        fact(t, "spread.l_receiptdate-l_shipdate", to_string(a[6]) + "," + to_string(a[7]));
    }
    fact(t, "order", "l_orderkey_row,l_linenumber");
    fact(t, "order_created", 1);
    fact(t, "pk", "l_orderkey,l_linenumber");
    fact(t, "pk_unique", (int64_t)!dup);
    fact(t, "pk_dense", 0);
    fact(t, "clustered_by_order", (int64_t)ovalid);
    li_off = move(off);
    write_int("orders", "li_offsets", "aux", "OFFSETS", li_off.p, nullptr, no + 1, " ref=lineitem", 4);
    fact("orders", "li_offsets", (int64_t)ovalid);
    flush_files();
}

int main(int argc, char** argv) {
    if (argc != 4) { fprintf(stderr, "usage: %s <csv_dir> <store_dir> <num_threads>\n", argv[0]); return 2; }
    CSV = argv[1]; STORE = argv[2]; NT = max(1, atoi(argv[3]));
    auto t0 = chrono::steady_clock::now();
    TSTART = t0; VERBOSE = getenv("ADB_VERBOSE") != nullptr;
    mkdir_or_die(STORE);
    POOL.start(NT - 1);
    load_pk_table("region", "r_regionkey", {});
    load_pk_table("nation", "n_nationkey", {{"n_regionkey", "region", "n_regionkey_row"}});
    load_pk_table("supplier", "s_suppkey", {{"s_nationkey", "nation", "s_nationkey_row"}});
    load_pk_table("customer", "c_custkey", {{"c_nationkey", "nation", "c_nationkey_row"}});
    load_pk_table("part", "p_partkey", {});
    load_partsupp();
    load_orders();
    load_lineitem();
    // catalog
    string cat = "# AgentDB store catalog (see CATALOG.md)\nstore format=adb1 block_rows=" + to_string(BLOCK) + "\n";
    for (auto& t : torder) {
        auto& m = tmeta[t];
        cat += "table " + t + " rows=" + to_string(m.rows) + " block=" + to_string(BLOCK) + "\n";
        for (auto& l : m.cols) cat += l + "\n";
        for (auto& l : m.rowids) cat += l + "\n";
        for (auto& l : m.aux) cat += l + "\n";
        for (auto& l : m.facts) cat += l + "\n";
        if (!m.exc.empty()) cat += m.exc + "\n";
    }
    write_whole(STORE + "/catalog.txt", cat.data(), cat.size());
    POOL.shutdown();
    double s = chrono::duration<double>(chrono::steady_clock::now() - t0).count();
    fprintf(stderr, "load: done in %.3f s\n", s);
    return 0;
}
