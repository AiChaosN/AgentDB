// apply.cpp -- AgentDB incremental maintenance:  ./apply <store_dir> <batch_dir> <num_threads>
// Applies a change batch (new orders + their lineitems, deleted order keys) to a store built by the E1 loader, in
// place, without the raw text: the result is byte-identical to what `load` builds from the updated raw files.
//
// Only orders/*, lineitem/* and catalog.txt can change (every other table and its facts is independent of them).
// Both tables keep load's row order -- orders by (o_orderdate, o_orderkey), lineitem grouped by order in that order --
// so the new tables are a merge of "old rows minus deleted orders" with the sorted new rows. The merge is described
// by a short list of segments (runs of old rows / runs of new rows); every column is produced from it in one
// parallel pass that also recomputes the exact statistics, zone maps, encodings and dictionaries load would choose.
// Files are written in place and only from the first differing byte (unchanged files are not touched at all).
#include "store.h"

#include <algorithm>
#include <array>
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
#include <unordered_map>
#include <unordered_set>

using namespace std;

static int NT = 1;
static const int64_t BLOCK = 16384;
static const uint32_t DICT_LIMIT = 65535;

[[noreturn]] static void die(const char* fmt, ...) {
    va_list ap; va_start(ap, fmt); fprintf(stderr, "apply: "); vfprintf(stderr, fmt, ap); fprintf(stderr, "\n"); va_end(ap);
    exit(1);
}

// ------------------------------------------------------------------------------------------------
// threads (same persistent pool as load.cpp)
// ------------------------------------------------------------------------------------------------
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
// reusable big output buffers (avoid re-faulting fresh pages for every column)
static Buf<uint8_t> SCR[2];
static uint8_t* scratch(int i, size_t bytes) { if (SCR[i].bytes < bytes) SCR[i].alloc(bytes); return SCR[i].p; }

static bool VERBOSE = false;
static chrono::steady_clock::time_point TSTART, TLAST;
static void phase(const char* what) {
    auto now = chrono::steady_clock::now();
    if (VERBOSE) fprintf(stderr, "  %8.3f s (+%6.3f)  %s\n", chrono::duration<double>(now - TSTART).count(),
                         chrono::duration<double>(now - TLAST).count(), what);
    TLAST = now;
}

// ------------------------------------------------------------------------------------------------
// output: in-place, write only [first differing byte, last differing byte]; fsync at the end
// ------------------------------------------------------------------------------------------------
static string STORE;
static vector<int> DIRTY_FDS;
static int64_t BYTES_WRITTEN = 0, FILES_WRITTEN = 0, FILES_SAME = 0;
static vector<string> WRITTEN, UNCHANGED;
static bool DO_SYNC = true, USE_MMAP_WRITE = true;

static size_t first_diff(const uint8_t* a, const uint8_t* b, size_t n) {
    const size_t CH = 1 << 20;
    size_t nc = (n + CH - 1) / CH;
    if (nc <= 4) {
        for (size_t c = 0; c < nc; c++) {
            size_t s = c * CH, e = min(n, s + CH);
            if (memcmp(a + s, b + s, e - s)) { for (size_t i = s; i < e; i++) if (a[i] != b[i]) return i; }
        }
        return n;
    }
    // parallel: first chunk that differs
    atomic<size_t> best{n};
    par((int64_t)nc, [&](int64_t c) {
        size_t s = (size_t)c * CH, e = min(n, s + CH);
        if (s >= best.load(memory_order_relaxed)) return;
        if (memcmp(a + s, b + s, e - s)) {
            for (size_t i = s; i < e; i++) if (a[i] != b[i]) {
                size_t cur = best.load(); while (i < cur && !best.compare_exchange_weak(cur, i)) {}
                break;
            }
        }
    });
    return best.load();
}
// last differing index in [from, n) or from-1... returns one past the last differing byte (>= from)
static size_t last_diff_end(const uint8_t* a, const uint8_t* b, size_t from, size_t n) {
    const size_t CH = 1 << 20;
    size_t e = n;
    while (e > from) {
        size_t s = e >= from + CH ? e - CH : from;
        if (memcmp(a + s, b + s, e - s)) { for (size_t i = e; i > s; i--) if (a[i - 1] != b[i - 1]) return i; }
        e = s;
    }
    return from;
}

static double T_PUT = 0;
static void put_file_(const string& rel, const void* data, size_t n);
static void put_file(const string& rel, const void* data, size_t n) {
    auto t0 = chrono::steady_clock::now();
    put_file_(rel, data, n);
    T_PUT += chrono::duration<double>(chrono::steady_clock::now() - t0).count();
}
static void put_file_(const string& rel, const void* data, size_t n) {
    string path = STORE + "/" + rel;
    int fd = ::open(path.c_str(), O_RDWR | O_CREAT, 0644);
    if (fd < 0) die("cannot open %s: %s", path.c_str(), strerror(errno));
    struct stat st; fstat(fd, &st); size_t os = (size_t)st.st_size;
    size_t f = 0, e = n;
    if (os) {
        void* m = mmap(nullptr, os, PROT_READ, MAP_SHARED, fd, 0);
        if (m == MAP_FAILED) die("mmap %s", path.c_str());
        size_t mn = min(os, n);
        f = first_diff((const uint8_t*)m, (const uint8_t*)data, mn);
        if (f == mn && os == n) { munmap(m, os); ::close(fd); FILES_SAME++; UNCHANGED.push_back(rel); return; }
        if (os == n) e = last_diff_end((const uint8_t*)m, (const uint8_t*)data, f, n);
        munmap(m, os);
    }
    if (os != n && ftruncate(fd, (off_t)n) != 0) die("ftruncate %s: %s", path.c_str(), strerror(errno));
    if (e > f && USE_MMAP_WRITE && e - f >= ((size_t)32 << 20)) {
        // big range: parallel memcpy into a shared writable mapping (buffered pwrite to one file is serialized
        // by the inode lock; page faults on a shared mapping are not)
        void* m = mmap(nullptr, n, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        if (m == MAP_FAILED) die("mmap %s for writing", path.c_str());
        const size_t CH = 4 << 20;
        size_t a0 = f & ~(size_t)4095;
        int64_t nc = (int64_t)((e - a0 + CH - 1) / CH);
        par(nc, [&](int64_t c) {
            size_t s = max(f, a0 + (size_t)c * CH), ee = min(e, a0 + (size_t)(c + 1) * CH);
            if (s < ee) memcpy((char*)m + s, (const char*)data + s, ee - s);
        });
        munmap(m, n);
        if (DO_SYNC) sync_file_range(fd, (off_t)f, (off_t)(e - f), SYNC_FILE_RANGE_WRITE);
    } else if (e > f) {
        const size_t CH = 8 << 20;
        int64_t nc = (int64_t)((e - f + CH - 1) / CH);
        par(nc, [&](int64_t c) {
            size_t s = f + (size_t)c * CH, ee = min(e, s + CH);
            const char* p = (const char*)data + s;
            while (s < ee) {
                ssize_t w = ::pwrite(fd, p, ee - s, (off_t)s);
                if (w < 0) { if (errno == EINTR) continue; die("write %s: %s", path.c_str(), strerror(errno)); }
                s += (size_t)w; p += w;
            }
        });
        if (DO_SYNC) sync_file_range(fd, (off_t)f, (off_t)(e - f), SYNC_FILE_RANGE_WRITE);
    }
    BYTES_WRITTEN += (int64_t)(e - f); FILES_WRITTEN++; WRITTEN.push_back(rel);
    DIRTY_FDS.push_back(fd);
}
static void remove_file(const string& rel) {
    string path = STORE + "/" + rel;
    if (::unlink(path.c_str()) == 0) WRITTEN.push_back("(removed) " + rel);
}
static void finish_files() {
    if (DO_SYNC) {
        par((int64_t)DIRTY_FDS.size(), [&](int64_t i) { fsync(DIRTY_FDS[i]); });
        for (const char* t : {"", "/orders", "/lineitem"}) {
            int d = ::open((STORE + t).c_str(), O_RDONLY | O_DIRECTORY);
            if (d >= 0) { fsync(d); ::close(d); }
        }
    }
    for (int fd : DIRTY_FDS) ::close(fd);
    DIRTY_FDS.clear();
}

// ------------------------------------------------------------------------------------------------
// schema (same as load.cpp)
// ------------------------------------------------------------------------------------------------
enum LT { INT32, INT64, DEC, DATE, CHAR1, STR };
struct ColDef { string name; LT t; string sql; int decl; };
struct TableDef { string name; vector<ColDef> cols; };
static const vector<TableDef> SCHEMA = {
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
// batch parsing (load.cpp's parser, for one file; a missing file is an empty batch part)
// ------------------------------------------------------------------------------------------------
struct PCol { LT t; Buf<int64_t> i64; Buf<int32_t> i32; Buf<uint8_t> c1; Buf<uint64_t> s; };
struct Exc { int col; int64_t row; string text; };
struct Parsed {
    string name; int64_t n = 0; const char* base = nullptr; size_t size = 0;
    vector<PCol> cols; vector<Exc> exc;
    ~Parsed() { if (base && size) munmap((void*)base, size); }
    int idx(const string& c) const { auto& d = tdef(name); for (size_t i = 0; i < d.cols.size(); i++) if (d.cols[i].name == c) return (int)i; die("no col %s", c.c_str()); }
    PCol& col(const string& c) { return cols[idx(c)]; }
    int64_t ival(int k, int64_t r) const { auto& c = cols[k]; return (c.t == INT32 || c.t == DATE) ? (int64_t)c.i32[r] : c.t == CHAR1 ? (int64_t)c.c1[r] : c.i64[r]; }
    string_view sv(int k, int64_t r) const { uint64_t x = cols[k].s[r]; return string_view(base + (x >> 16), x & 0xffff); }
};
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
static unique_ptr<Parsed> parse_file(const string& path, const TableDef& def) {
    auto P = make_unique<Parsed>(); P->name = def.name;
    int nc = (int)def.cols.size();
    P->cols.resize(nc);
    for (int k = 0; k < nc; k++) P->cols[k].t = def.cols[k].t;
    int fd = ::open(path.c_str(), O_RDONLY);
    size_t size = 0; const char* base = nullptr;
    if (fd >= 0) {
        struct stat st; fstat(fd, &st); size = (size_t)st.st_size;
        if (size) {
            void* m = mmap(nullptr, size, PROT_READ, MAP_PRIVATE, fd, 0);
            if (m == MAP_FAILED) die("mmap %s", path.c_str());
            base = (const char*)m;
        }
        ::close(fd);
    }
    P->base = base; P->size = size;
    if (size && base[size - 1] != '\n') die("%s: last line not terminated", path.c_str());
    int64_t n = 0;
    for (size_t i = 0; i < size; i++) n += base[i] == '\n';
    P->n = n;
    for (int k = 0; k < nc; k++) {
        auto& pc = P->cols[k];
        switch (pc.t) {
            case INT64: case DEC: pc.i64.alloc(n); break;
            case INT32: case DATE: pc.i32.alloc(n); break;
            case CHAR1: pc.c1.alloc(n); break;
            case STR: pc.s.alloc(n); break;
        }
    }
    const char* p = base; const char* fend = base + size; int64_t r = 0;
    while (p < fend) {
        for (int k = 0; k < nc; k++) {
            const char delim = (k == nc - 1) ? '\n' : '|';
            auto& pc = P->cols[k];
            const char* fs = p;
            switch (pc.t) {
                case INT32: case INT64: {
                    bool neg = false; if (*p == '-') { neg = true; p++; }
                    const char* d0 = p; uint64_t v = 0;
                    while ((unsigned)(*p - '0') < 10u) { v = v * 10 + (unsigned)(*p - '0'); p++; }
                    if (p == d0 || *p != delim) die("%s row %ld col %d: bad integer", path.c_str(), (long)r, k);
                    if ((p - d0 > 1 && *d0 == '0') || (neg && v == 0)) P->exc.push_back({k, r, string(fs, p)});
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
                        die("%s row %ld col %d: bad decimal", path.c_str(), (long)r, k);
                    v = v * 100 + (unsigned)(p[1] - '0') * 10 + (unsigned)(p[2] - '0');
                    if ((p - d0 > 1 && *d0 == '0') || (neg && v == 0)) P->exc.push_back({k, r, string(fs, p + 3)});
                    pc.i64[r] = neg ? (int64_t)(0 - v) : (int64_t)v;
                    p += 4;
                    break;
                }
                case DATE: {
                    if (p[4] != '-' || p[7] != '-' || p[10] != delim) die("%s row %ld col %d: bad date", path.c_str(), (long)r, k);
                    int y = (p[0] - '0') * 1000 + (p[1] - '0') * 100 + (p[2] - '0') * 10 + (p[3] - '0');
                    unsigned mo = (unsigned)((p[5] - '0') * 10 + (p[6] - '0')), d = (unsigned)((p[8] - '0') * 10 + (p[9] - '0'));
                    pc.i32[r] = adb::days_from_civil(y, mo, d);
                    p += 11;
                    break;
                }
                case CHAR1: {
                    if (p[1] != delim) die("%s row %ld col %d: CHAR(1) value is not exactly one byte", path.c_str(), (long)r, k);
                    pc.c1[r] = (uint8_t)*p; p += 2;
                    break;
                }
                case STR: {
                    const char* q = find_ch(p, fend, delim);
                    size_t len = (size_t)(q - p);
                    if (len > 0xffff) die("%s row %ld col %d: string too long", path.c_str(), (long)r, k);
                    pc.s[r] = ((uint64_t)(p - base) << 16) | len;
                    p = q + 1;
                    break;
                }
            }
        }
        if (p[-1] != '\n') die("%s row %ld: too many fields", path.c_str(), (long)r);
        r++;
    }
    return P;
}
static vector<int64_t> read_keys(const string& path) {
    vector<int64_t> v;
    FILE* f = fopen(path.c_str(), "r");
    if (!f) return v;
    char buf[256];
    while (fgets(buf, sizeof buf, f)) { char* e; long long x = strtoll(buf, &e, 10); if (e != buf) v.push_back(x); }
    fclose(f);
    return v;
}

// ------------------------------------------------------------------------------------------------
// merge plan: segments of final rows, each a run of old rows or of new rows (new rows in final order)
// ------------------------------------------------------------------------------------------------
struct Seg { int64_t dst, len, src; bool old; };
static int64_t seg_find(const vector<Seg>& S, int64_t a) {   // segment containing final row a (segments non-empty)
    int64_t lo = 0, hi = (int64_t)S.size();
    while (lo < hi) { int64_t m = (lo + hi) / 2; if (S[m].dst <= a) lo = m + 1; else hi = m; }
    return lo - 1;
}
static void push_seg(vector<Seg>& S, int64_t dst, int64_t len, int64_t src, bool old) {
    if (len <= 0) return;
    if (!S.empty()) { Seg& b = S.back(); if (b.old == old && b.dst + b.len == dst && b.src + b.len == src) { b.len += len; return; } }
    S.push_back({dst, len, src, old});
}
// final row of an old row (-1 if deleted) / of a new row (exceptions only: rare, linear scan is fine)
static int64_t map_row(const vector<Seg>& S, int64_t r, bool old) {
    for (auto& g : S) if (g.old == old && r >= g.src && r < g.src + g.len) return g.dst + (r - g.src);
    return -1;
}

// typed fill of final int values from (old column, new values, segments)
using Fill = function<void(int64_t, int64_t, int64_t*)>;
template <class OT>
static void fill_merge_t(const OT* old, const int64_t* oldmap, const int64_t* nv, const vector<Seg>& S, int64_t a, int64_t len, int64_t* out) {
    int64_t k = seg_find(S, a);
    while (len > 0) {
        const Seg& g = S[k]; int64_t off = a - g.dst; int64_t take = min(len, g.len - off);
        if (g.old) {
            const OT* p = old + g.src + off;
            if (oldmap) for (int64_t i = 0; i < take; i++) out[i] = oldmap[p[i]];
            else for (int64_t i = 0; i < take; i++) out[i] = (int64_t)p[i];
        } else memcpy(out, nv + g.src + off, (size_t)take * 8);
        out += take; a += take; len -= take; k++;
    }
}
// old value type: 1,2,4,8 = signed int of that width; -1,-2 = unsigned 1/2 bytes (char1, dict codes)
static Fill merge_fill(const void* old, int otype, const int64_t* oldmap, const int64_t* nv, const vector<Seg>& S) {
    return [=, &S](int64_t a, int64_t len, int64_t* out) {
        switch (otype) {
            case 1: fill_merge_t((const int8_t*)old, oldmap, nv, S, a, len, out); break;
            case 2: fill_merge_t((const int16_t*)old, oldmap, nv, S, a, len, out); break;
            case 4: fill_merge_t((const int32_t*)old, oldmap, nv, S, a, len, out); break;
            case 8: fill_merge_t((const int64_t*)old, oldmap, nv, S, a, len, out); break;
            case -1: fill_merge_t((const uint8_t*)old, oldmap, nv, S, a, len, out); break;
            case -2: fill_merge_t((const uint16_t*)old, oldmap, nv, S, a, len, out); break;
            default: die("bad otype");
        }
    };
}

// ------------------------------------------------------------------------------------------------
// integer-like columns (ints, decimals, dates, rowids, offsets): exactly load's write_int statistics
// ------------------------------------------------------------------------------------------------
static int width_for(int64_t mn, int64_t mx) {
    if (mn >= INT8_MIN && mx <= INT8_MAX) return 1;
    if (mn >= INT16_MIN && mx <= INT16_MAX) return 2;
    if (mn >= INT32_MIN && mx <= INT32_MAX) return 4;
    return 8;
}
struct IntRes { int64_t mn = 0, mx = 0, ndv = 0; int w = 1; bool sorted = true, strict = true; };

static IntRes process_int(const string& rel, int64_t n, const Fill& fill, int64_t emin, int64_t emax, int force_w) {
    IntRes R;
    int w = force_w ? force_w : width_for(emin, emax);
    int64_t nb = (n + BLOCK - 1) / BLOCK;
    uint8_t* out = scratch(0, (size_t)n * w);
    vector<int64_t> zone((size_t)2 * nb);
    struct BS { int64_t first, last, changes; uint8_t so, st; };
    vector<BS> bs(nb);
    bool usebm = n > 0 && (uint64_t)(emax - emin) < (1ull << 27);
    Buf<uint64_t> bm; if (usebm) bm.alloc(((uint64_t)(emax - emin) + 64) / 64);
    par(nb, [&](int64_t b) {
        static thread_local vector<int64_t> tmp;
        if (tmp.size() < (size_t)BLOCK) tmp.resize(BLOCK);
        int64_t s = b * BLOCK, e = min(n, s + BLOCK), m = e - s;
        int64_t* v = tmp.data();
        fill(s, m, v);
        int64_t mn = INT64_MAX, mx = INT64_MIN;
        for (int64_t i = 0; i < m; i++) { mn = v[i] < mn ? v[i] : mn; mx = v[i] > mx ? v[i] : mx; }
        int64_t down = 0, eq = 0;
        for (int64_t i = 1; i < m; i++) { down += v[i] < v[i - 1]; eq += v[i] == v[i - 1]; }
        int64_t ne = 0; for (int64_t i = 1; i < m; i++) ne += v[i] != v[i - 1];
        zone[2 * b] = mn; zone[2 * b + 1] = mx;
        bs[b] = {v[0], v[m - 1], ne, (uint8_t)(down == 0), (uint8_t)(down == 0 && eq == 0)};
        switch (w) {
            case 1: { int8_t* o = (int8_t*)out + s; for (int64_t i = 0; i < m; i++) o[i] = (int8_t)v[i]; break; }
            case 2: { int16_t* o = (int16_t*)out + s; for (int64_t i = 0; i < m; i++) o[i] = (int16_t)v[i]; break; }
            case 4: { int32_t* o = (int32_t*)out + s; for (int64_t i = 0; i < m; i++) o[i] = (int32_t)v[i]; break; }
            default: memcpy((int64_t*)out + s, v, (size_t)m * 8); break;
        }
        if (usebm && mn >= emin && mx <= emax) {
            for (int64_t i = 0; i < m; i++) {
                uint64_t x = (uint64_t)(v[i] - emin); uint64_t bit = 1ull << (x & 63);
                if (!(__atomic_load_n(&bm[x >> 6], __ATOMIC_RELAXED) & bit)) __atomic_fetch_or(&bm[x >> 6], bit, __ATOMIC_RELAXED);
            }
        }
    });
    int64_t gmin = 0, gmax = 0;
    if (n) {
        gmin = INT64_MAX; gmax = INT64_MIN;
        for (int64_t b = 0; b < nb; b++) { gmin = min(gmin, zone[2 * b]); gmax = max(gmax, zone[2 * b + 1]); }
    }
    if (force_w && width_for(gmin, gmax) > force_w) die("%s does not fit forced width", rel.c_str());
    if (n && (gmin < emin || gmax > emax)) die("%s: internal error, value outside expected range", rel.c_str());
    if (!force_w && width_for(gmin, gmax) != w) return process_int(rel, n, fill, gmin, gmax, 0);   // range shrank: narrower
    int64_t changes = 0;
    for (int64_t b = 0; b < nb; b++) {
        R.sorted &= bs[b].so; R.strict &= bs[b].st; changes += bs[b].changes;
        if (b) { R.sorted &= bs[b - 1].last <= bs[b].first; R.strict &= bs[b - 1].last < bs[b].first; changes += bs[b - 1].last != bs[b].first; }
    }
    R.w = w; R.mn = gmin; R.mx = gmax;
    if (n == 0) R.ndv = 0;
    else if (R.strict) R.ndv = n;
    else if (R.sorted) R.ndv = 1 + changes;
    else if ((uint64_t)(gmax - gmin) < (1ull << 27)) {
        if (!usebm) {   // expected range was too wide for the fused bitmap, the final one is not: separate pass
            emin = gmin; emax = gmax;
            bm.alloc(((uint64_t)(emax - emin) + 64) / 64);
            par(nb, [&](int64_t b) {
                int64_t s = b * BLOCK, e = min(n, s + BLOCK);
                for (int64_t i = s; i < e; i++) {
                    int64_t x0;
                    switch (w) { case 1: x0 = ((int8_t*)out)[i]; break; case 2: x0 = ((int16_t*)out)[i]; break; case 4: x0 = ((int32_t*)out)[i]; break; default: x0 = ((int64_t*)out)[i]; }
                    uint64_t x = (uint64_t)(x0 - emin); uint64_t bit = 1ull << (x & 63);
                    if (!(__atomic_load_n(&bm[x >> 6], __ATOMIC_RELAXED) & bit)) __atomic_fetch_or(&bm[x >> 6], bit, __ATOMIC_RELAXED);
                }
            });
        }
        int64_t words = (int64_t)bm.n, npp = nparts(words, 1 << 14);
        vector<int64_t> pc(npp, 0);
        par(npp, [&](int64_t p) { int64_t s = words * p / npp, e = words * (p + 1) / npp, c = 0; for (int64_t i = s; i < e; i++) c += __builtin_popcountll(bm[i]); pc[p] = c; });
        R.ndv = 0; for (auto c : pc) R.ndv += c;
    } else R.ndv = -1;
    put_file(rel + ".v", out, (size_t)n * w);
    put_file(rel + ".z", zone.data(), (size_t)16 * nb);
    return R;
}
static string int_line(const string& kind, const string& t, const string& name, const string& sql, int64_t n, const IntRes& I, const string& extra) {
    return kind + " " + t + " " + name + " sql=" + sql + " enc=int width=" + to_string(I.w) + " n=" + to_string(n) +
           " min=" + to_string(I.mn) + " max=" + to_string(I.mx) + " ndv=" + to_string(I.ndv) + " sorted=" + to_string((int)I.sorted) +
           " strict=" + to_string((int)I.strict) + " zone=1" + extra;
}

// CHAR(1): raw bytes, exactly load's write_char1
static string process_char1(const string& t, const ColDef& d, int64_t n, const Fill& fill) {
    int64_t nb = (n + BLOCK - 1) / BLOCK;
    uint8_t* out = scratch(0, (size_t)n);
    vector<int64_t> zone((size_t)2 * nb);
    vector<array<uint64_t, 4>> seen(nb);
    vector<uint8_t> bso(nb);
    par(nb, [&](int64_t b) {
        static thread_local vector<int64_t> tmp;
        if (tmp.size() < (size_t)BLOCK) tmp.resize(BLOCK);
        int64_t s = b * BLOCK, e = min(n, s + BLOCK), m = e - s;
        fill(s, m, tmp.data());
        int mn = 256, mx = -1; bool so = true; int prev = 0; array<uint64_t, 4> sn{0, 0, 0, 0};
        for (int64_t i = 0; i < m; i++) {
            uint8_t v = (uint8_t)tmp[i]; out[s + i] = v;
            mn = min<int>(mn, v); mx = max<int>(mx, v); sn[v >> 6] |= 1ull << (v & 63);
            if (i) so &= v >= prev;
            prev = v;
        }
        zone[2 * b] = mn; zone[2 * b + 1] = mx; seen[b] = sn; bso[b] = so;
    });
    array<uint64_t, 4> all{0, 0, 0, 0}; int64_t mn = 0, mx = 0; bool sorted = true;
    for (int64_t b = 0; b < nb; b++) {
        for (int k = 0; k < 4; k++) all[k] |= seen[b][k];
        mn = b ? min(mn, zone[2 * b]) : zone[2 * b]; mx = b ? max(mx, zone[2 * b + 1]) : zone[2 * b + 1];
        sorted &= bso[b]; if (b) sorted &= out[b * BLOCK - 1] <= out[b * BLOCK];
    }
    int64_t ndv = 0; for (int k = 0; k < 4; k++) ndv += __builtin_popcountll(all[k]);
    string rel = t + "/" + d.name;
    put_file(rel + ".v", out, (size_t)n);
    put_file(rel + ".z", zone.data(), (size_t)16 * nb);
    return "col " + t + " " + d.name + " sql=CHAR decl=1 enc=char1 width=1 n=" + to_string(n) + " min=" + to_string(mn) +
           " max=" + to_string(mx) + " ndv=" + to_string(ndv) + " minlen=1 maxlen=1 sorted=" + to_string((int)sorted) + " zone=1";
}

// ------------------------------------------------------------------------------------------------
// string columns
// ------------------------------------------------------------------------------------------------
static inline uint64_t hash_bytes(const char* p, size_t n) {
    uint64_t h = 0x9E3779B97F4A7C15ull ^ (n * 0xff51afd7ed558ccdull);
    while (n >= 8) { uint64_t w; memcpy(&w, p, 8); h = (h ^ w) * 0x9FB21C651E98DF25ull; h ^= h >> 29; p += 8; n -= 8; }
    if (n) { uint64_t w = 0; memcpy(&w, p, n); h = (h ^ w) * 0x9FB21C651E98DF25ull; h ^= h >> 29; }
    h ^= h >> 32; h *= 0xD6E8FEB86659FD93ull; h ^= h >> 32;
    return h;
}
struct SvHash { size_t operator()(string_view s) const { return hash_bytes(s.data(), s.size()); } };

struct StrCtx {                 // everything needed to produce the final values of one string column
    string t; const ColDef* d; int64_t n;
    const adb::Column* oc;      // old column
    const vector<Seg>* S;
    vector<string_view> ns;     // new values, final new order
    string_view final_at(int64_t i) const {
        int64_t k = seg_find(*S, i); const Seg& g = (*S)[k];
        return g.old ? oc->str(g.src + (i - g.dst)) : ns[g.src + (i - g.dst)];
    }
};
static string dict_line(const StrCtx& C, int w, int64_t mn, int64_t mx, int64_t k, int64_t minlen, int64_t maxlen, bool sorted) {
    return "col " + C.t + " " + C.d->name + " sql=" + C.d->sql + " enc=dict width=" + to_string(w) + " n=" + to_string(C.n) +
           " min=" + to_string(C.n ? mn : 0) + " max=" + to_string(C.n ? mx : 0) + " ndv=" + to_string(k) +
           " decl=" + to_string(C.d->decl) + " minlen=" + to_string(minlen) + " maxlen=" + to_string(maxlen) +
           " sorted=" + to_string((int)sorted) + " zone=1";
}
static vector<char> dict_file(const vector<string_view>& D) {
    size_t tot = 0; for (auto& s : D) tot += s.size();
    uint32_t k = (uint32_t)D.size();
    vector<char> dv(4 * (size_t)(k + 2) + tot);
    uint32_t* hdr = (uint32_t*)dv.data(); hdr[0] = k;
    char* bytes = dv.data() + 4 * (size_t)(k + 2); uint32_t off = 0;
    for (uint32_t c = 0; c < k; c++) { hdr[1 + c] = off; memcpy(bytes + off, D[c].data(), D[c].size()); off += (uint32_t)D[c].size(); }
    hdr[1 + k] = off;
    return dv;
}
// codes pass: final codes (old codes mapped through oldmap, new rows given), zone map, sortedness, seen codes
struct CodeRes { int64_t mn = 0, mx = 0; bool sorted = true; vector<uint64_t> seen; vector<int64_t> zone; };
static CodeRes code_pass(const StrCtx& C, int w, const Fill& fill, uint8_t* out, size_t kdict) {
    int64_t n = C.n, nb = (n + BLOCK - 1) / BLOCK;
    CodeRes R; R.zone.assign((size_t)2 * nb, 0); R.seen.assign((kdict + 64) / 64, 0);
    vector<uint8_t> bso(nb);
    par(nb, [&](int64_t b) {
        static thread_local vector<int64_t> tmp;
        if (tmp.size() < (size_t)BLOCK) tmp.resize(BLOCK);
        int64_t s = b * BLOCK, e = min(n, s + BLOCK), m = e - s;
        int64_t* v = tmp.data();
        fill(s, m, v);
        int64_t mn = INT64_MAX, mx = -1; bool so = true;
        for (int64_t i = 0; i < m; i++) {
            uint32_t c = (uint32_t)v[i];
            if (w == 1) out[s + i] = (uint8_t)c; else ((uint16_t*)out)[s + i] = (uint16_t)c;
            mn = min<int64_t>(mn, c); mx = max<int64_t>(mx, c); if (i) so &= v[i] >= v[i - 1];
            uint64_t bit = 1ull << (c & 63);
            if (!(__atomic_load_n(&R.seen[c >> 6], __ATOMIC_RELAXED) & bit)) __atomic_fetch_or(&R.seen[c >> 6], bit, __ATOMIC_RELAXED);
        }
        R.zone[2 * b] = mn; R.zone[2 * b + 1] = mx; bso[b] = so;
    });
    auto at = [&](int64_t i) -> uint32_t { return w == 1 ? out[i] : ((uint16_t*)out)[i]; };
    R.mn = INT64_MAX; R.mx = -1;
    for (int64_t b = 0; b < nb; b++) { R.sorted &= bso[b]; if (b) R.sorted &= at(b * BLOCK - 1) <= at(b * BLOCK); R.mn = min(R.mn, R.zone[2 * b]); R.mx = max(R.mx, R.zone[2 * b + 1]); }
    return R;
}

// Generic path (rare: encoding changes, fixstr, small tables): materialize the final strings and run load's logic.
static string str_generic(const StrCtx& C) {
    phase(("    generic string path " + C.t + "." + C.d->name).c_str());
    int64_t n = C.n;
    vector<string_view> fs(n);
    par((int64_t)C.S->size(), [&](int64_t k) {
        const Seg& g = (*C.S)[k];
        for (int64_t i = 0; i < g.len; i++) fs[g.dst + i] = g.old ? C.oc->str(g.src + i) : C.ns[g.src + i];
    });
    int64_t minlen = INT64_MAX, maxlen = -1;
    for (auto& s : fs) { minlen = min<int64_t>(minlen, (int64_t)s.size()); maxlen = max<int64_t>(maxlen, (int64_t)s.size()); }
    if (!n) minlen = maxlen = 0;
    string lens = " decl=" + to_string(C.d->decl) + " minlen=" + to_string(minlen) + " maxlen=" + to_string(maxlen);
    string rel = C.t + "/" + C.d->name;
    bool dict = n >= 2;
    if (dict && n > 2 * 65536) {   // load's sample pre-check (load samples in input order; we use final order)
        unordered_set<string_view, SvHash> smp; int64_t step = n / 65536, taken = 0;
        for (int64_t i = 0; i < n && taken < 65536; i += step, taken++) { smp.insert(fs[i]); if (smp.size() > 32768) { dict = false; break; } }
    }
    unordered_map<string_view, uint32_t, SvHash> G;
    if (dict) {
        for (auto& s : fs) { G.emplace(s, 0); if (G.size() > DICT_LIMIT) break; }
        if (G.size() > DICT_LIMIT || (int64_t)G.size() * 2 > n) dict = false;
    }
    if (dict) {
        vector<string_view> D; D.reserve(G.size()); for (auto& e : G) D.push_back(e.first);
        sort(D.begin(), D.end());
        for (uint32_t c = 0; c < D.size(); c++) G[D[c]] = c;
        int w = D.size() <= 256 ? 1 : 2;
        uint8_t* out = scratch(0, (size_t)n * w);
        Buf<int64_t> codes(n);
        par(nparts(n), [&](int64_t p) { int64_t pp = nparts(n), b = n * p / pp, e = n * (p + 1) / pp; for (int64_t i = b; i < e; i++) codes[i] = G.find(fs[i])->second; });
        const int64_t* cp = codes.p;
        Fill f = [cp](int64_t a, int64_t len, int64_t* o) { memcpy(o, cp + a, (size_t)len * 8); };
        CodeRes R = code_pass(C, w, f, out, D.size());
        auto dv = dict_file(D);
        put_file(rel + ".v", out, (size_t)n * w);
        put_file(rel + ".z", R.zone.data(), R.zone.size() * 8);
        put_file(rel + ".d", dv.data(), dv.size());
        remove_file(rel + ".o");
        return "col " + C.t + " " + C.d->name + " sql=" + C.d->sql + " enc=dict width=" + to_string(w) + " n=" + to_string(n) +
               " min=" + to_string(n ? R.mn : 0) + " max=" + to_string(n ? R.mx : 0) + " ndv=" + to_string(D.size()) + lens +
               " sorted=" + to_string((int)R.sorted) + " zone=1";
    }
    if (n > 0 && minlen == maxlen) {
        int64_t L = minlen;
        uint8_t* out = scratch(0, (size_t)(n * L));
        par(nparts(n), [&](int64_t p) { int64_t pp = nparts(n), b = n * p / pp, e = n * (p + 1) / pp; for (int64_t i = b; i < e; i++) memcpy(out + i * L, fs[i].data(), (size_t)L); });
        put_file(rel + ".v", out, (size_t)(n * L));
        remove_file(rel + ".o"); remove_file(rel + ".z"); remove_file(rel + ".d");
        return "col " + C.t + " " + C.d->name + " sql=" + C.d->sql + " enc=fixstr width=" + to_string(L) + " n=" + to_string(n) + lens + " zone=0";
    }
    uint64_t total = 0; for (auto& s : fs) total += s.size();
    int ow = total <= 0xffffffffull ? 4 : 8;
    uint8_t* ob = scratch(1, (size_t)(n + 1) * ow);
    uint8_t* bb = scratch(0, (size_t)total);
    uint64_t o = 0;
    for (int64_t i = 0; i < n; i++) {
        if (ow == 4) ((uint32_t*)ob)[i] = (uint32_t)o; else ((uint64_t*)ob)[i] = o;
        memcpy(bb + o, fs[i].data(), fs[i].size()); o += fs[i].size();
    }
    if (ow == 4) ((uint32_t*)ob)[n] = (uint32_t)total; else ((uint64_t*)ob)[n] = total;
    put_file(rel + ".o", ob, (size_t)(n + 1) * ow);
    put_file(rel + ".v", bb, (size_t)total);
    remove_file(rel + ".z"); remove_file(rel + ".d");
    return "col " + C.t + " " + C.d->name + " sql=" + C.d->sql + " enc=str width=" + to_string(ow) + " n=" + to_string(n) +
           " bytes=" + to_string(total) + lens + " zone=0";
}

// Dictionary column that stays a dictionary (the common case): remap codes, extend/shrink the dictionary if needed.
static string str_dict(const StrCtx& C) {
    const adb::Column& oc = *C.oc;
    int64_t n = C.n;
    vector<string_view> OD(oc.dict_n);
    for (uint32_t c = 0; c < oc.dict_n; c++) OD[c] = oc.dict_value(c);
    // new strings not yet in the dictionary
    vector<string_view> add;
    {
        unordered_set<string_view, SvHash> seen;
        for (auto& s : C.ns) if (oc.dict_find(s) < 0 && seen.insert(s).second) add.push_back(s);
        sort(add.begin(), add.end());
    }
    vector<string_view> E; E.reserve(OD.size() + add.size());
    merge(OD.begin(), OD.end(), add.begin(), add.end(), back_inserter(E));
    if (E.size() > DICT_LIMIT) return str_generic(C);
    auto code_in = [](const vector<string_view>& D, string_view s) -> int64_t { return lower_bound(D.begin(), D.end(), s) - D.begin(); };
    vector<int64_t> oldmap(max<size_t>(OD.size(), 1)), nv(C.ns.size());
    {
        size_t j = 0;   // OD is a subsequence of E (both sorted)
        for (size_t c = 0; c < OD.size(); c++) { while (E[j] != OD[c]) j++; oldmap[c] = (int64_t)j; }
    }
    for (size_t i = 0; i < C.ns.size(); i++) nv[i] = code_in(E, C.ns[i]);
    bool identity = add.empty();
    int otype = oc.width == 1 ? -1 : -2;
    int w = E.size() <= 256 ? 1 : 2;
    uint8_t* out = scratch(0, (size_t)n * 2);
    CodeRes R = code_pass(C, w, merge_fill(oc.values, otype, identity ? nullptr : oldmap.data(), nv.data(), *C.S), out, E.size());
    size_t k = 0; for (auto x : R.seen) k += (size_t)__builtin_popcountll(x);
    vector<string_view> F = E;
    if (k < E.size()) {   // some strings disappeared with the deleted rows: shrink the dictionary, recode
        vector<int64_t> e2f(E.size(), -1); F.clear();
        for (size_t c = 0; c < E.size(); c++) if (R.seen[c >> 6] >> (c & 63) & 1) { e2f[c] = (int64_t)F.size(); F.push_back(E[c]); }
        for (auto& x : oldmap) x = e2f[x] < 0 ? 0 : e2f[x];
        for (auto& x : nv) x = e2f[x];
        w = F.size() <= 256 ? 1 : 2;
        R = code_pass(C, w, merge_fill(oc.values, otype, oldmap.data(), nv.data(), *C.S), out, F.size());
    }
    int64_t kf = (int64_t)F.size();
    // load's decision: dict iff n >= 2, <= 65535 distinct, 2*distinct <= n (and its sample pre-check cannot fail
    // when there are <= 32768 distinct values)
    if (!(n >= 2 && kf <= (int64_t)DICT_LIMIT && kf * 2 <= n && (n <= 2 * 65536 || kf <= 32768))) return str_generic(C);
    int64_t minlen = INT64_MAX, maxlen = -1;
    for (auto& s : F) { minlen = min<int64_t>(minlen, (int64_t)s.size()); maxlen = max<int64_t>(maxlen, (int64_t)s.size()); }
    string rel = C.t + "/" + C.d->name;
    auto dv = dict_file(F);
    put_file(rel + ".v", out, (size_t)n * w);
    put_file(rel + ".z", R.zone.data(), R.zone.size() * 8);
    put_file(rel + ".d", dv.data(), dv.size());
    return dict_line(C, w, R.mn, R.mx, kf, minlen, maxlen, R.sorted);
}

// Variable-length string column that stays variable-length (the common case): offsets + concatenated bytes.
template <class OO, class NO>
static void str_offsets(const StrCtx& C, const OO* oo, const vector<uint64_t>& nso, const vector<uint64_t>& sbd, NO* out, int64_t* bmin, int64_t* bmax) {
    const vector<Seg>& S = *C.S; int64_t n = C.n, nb = (n + BLOCK - 1) / BLOCK;
    par(nb, [&](int64_t b) {
        int64_t a = b * BLOCK, e = min(n, a + BLOCK);
        int64_t k = seg_find(S, a); int64_t mn = INT64_MAX, mx = -1;
        while (a < e) {
            const Seg& g = S[k]; int64_t off = a - g.dst, take = min(e - a, g.len - off);
            uint64_t base = sbd[k];
            if (g.old) {
                const OO* p = oo + g.src; uint64_t o0 = (uint64_t)p[0];
                for (int64_t i = off; i < off + take; i++) {
                    out[g.dst + i] = (NO)((uint64_t)p[i] - o0 + base);
                    int64_t l = (int64_t)((uint64_t)p[i + 1] - (uint64_t)p[i]); mn = min(mn, l); mx = max(mx, l);
                }
            } else {
                const uint64_t* p = nso.data() + g.src; uint64_t o0 = p[0];
                for (int64_t i = off; i < off + take; i++) {
                    out[g.dst + i] = (NO)(p[i] - o0 + base);
                    int64_t l = (int64_t)(p[i + 1] - p[i]); mn = min(mn, l); mx = max(mx, l);
                }
            }
            a += take; k++;
        }
        bmin[b] = mn; bmax[b] = mx;
    });
}
static string str_var(const StrCtx& C) {
    const adb::Column& oc = *C.oc;
    const vector<Seg>& S = *C.S;
    int64_t n = C.n;
    if (n <= 2 * 65536) return str_generic(C);   // small: full dictionary check needed
    // load's sample pre-check: > 32768 distinct among 65536 evenly spaced rows => not a dictionary
    {
        unordered_set<string_view, SvHash> smp; smp.reserve(65536);
        int64_t step = n / 65536, taken = 0; bool over = false;
        for (int64_t i = 0; i < n && taken < 65536; i += step, taken++) { smp.insert(C.final_at(i)); if (smp.size() > 32768) { over = true; break; } }
        if (!over) return str_generic(C);
    }
    auto ooff = [&](int64_t i) -> uint64_t { return oc.width == 4 ? ((const uint32_t*)oc.offsets)[i] : ((const uint64_t*)oc.offsets)[i]; };
    vector<uint64_t> nso(C.ns.size() + 1, 0);
    for (size_t i = 0; i < C.ns.size(); i++) nso[i + 1] = nso[i] + C.ns[i].size();
    vector<uint64_t> sbd(S.size() + 1, 0);
    for (size_t k = 0; k < S.size(); k++) {
        const Seg& g = S[k];
        uint64_t len = g.old ? ooff(g.src + g.len) - ooff(g.src) : nso[g.src + g.len] - nso[g.src];
        sbd[k + 1] = sbd[k] + len;
    }
    uint64_t total = sbd[S.size()];
    int ow = total <= 0xffffffffull ? 4 : 8;
    int64_t nb = (n + BLOCK - 1) / BLOCK;
    uint8_t* ob = scratch(1, (size_t)(n + 1) * ow);
    vector<int64_t> bmin(nb), bmax(nb);
    if (oc.width == 4) { if (ow == 4) str_offsets(C, (const uint32_t*)oc.offsets, nso, sbd, (uint32_t*)ob, bmin.data(), bmax.data()); else str_offsets(C, (const uint32_t*)oc.offsets, nso, sbd, (uint64_t*)ob, bmin.data(), bmax.data()); }
    else { if (ow == 4) str_offsets(C, (const uint64_t*)oc.offsets, nso, sbd, (uint32_t*)ob, bmin.data(), bmax.data()); else str_offsets(C, (const uint64_t*)oc.offsets, nso, sbd, (uint64_t*)ob, bmin.data(), bmax.data()); }
    if (ow == 4) ((uint32_t*)ob)[n] = (uint32_t)total; else ((uint64_t*)ob)[n] = total;
    int64_t minlen = *min_element(bmin.begin(), bmin.end()), maxlen = *max_element(bmax.begin(), bmax.end());
    if (minlen == maxlen) return str_generic(C);   // became fixed-length
    // bytes: segment copies, big segments split
    uint8_t* bb = scratch(0, (size_t)total);
    const char* ov = (const char*)oc.values;
    struct Piece { uint64_t dst, len; const char* src; int64_t seg; };
    vector<Piece> pcs;
    const uint64_t PC = 1 << 20;
    for (size_t k = 0; k < S.size(); k++) {
        const Seg& g = S[k];
        uint64_t len = sbd[k + 1] - sbd[k];
        if (!g.old) { pcs.push_back({sbd[k], len, nullptr, (int64_t)k}); continue; }   // new strings: copied one by one
        const char* src = ov + ooff(g.src);
        for (uint64_t o = 0; o < len; o += PC) pcs.push_back({sbd[k] + o, min(PC, len - o), src + o, (int64_t)k});
    }
    par((int64_t)pcs.size(), [&](int64_t i) {
        const Piece& p = pcs[i];
        if (p.src) { memcpy(bb + p.dst, p.src, p.len); return; }
        const Seg& g = S[p.seg]; uint64_t o = p.dst;
        for (int64_t j = g.src; j < g.src + g.len; j++) { memcpy(bb + o, C.ns[j].data(), C.ns[j].size()); o += C.ns[j].size(); }
    });
    string rel = C.t + "/" + C.d->name;
    put_file(rel + ".o", ob, (size_t)(n + 1) * ow);
    put_file(rel + ".v", bb, (size_t)total);
    return "col " + C.t + " " + C.d->name + " sql=" + C.d->sql + " enc=str width=" + to_string(ow) + " n=" + to_string(n) +
           " bytes=" + to_string(total) + " decl=" + to_string(C.d->decl) + " minlen=" + to_string(minlen) +
           " maxlen=" + to_string(maxlen) + " zone=0";
}
static string process_str(const StrCtx& C) {
    switch (C.oc->enc) {
        case adb::Enc::Dict: return str_dict(C);
        case adb::Enc::Str: return str_var(C);
        default: return str_generic(C);
    }
}

// ------------------------------------------------------------------------------------------------
// primary-key lookups in unchanged tables (load: dense => key - base, else exact key match; tables are PK-sorted)
// ------------------------------------------------------------------------------------------------
struct PkLookup {
    bool dense = false; int64_t base = 0, n = 0; const adb::Column* key = nullptr;
    PkLookup(const adb::Table& T, const string& pk) {
        n = T.rows; key = &T.col(pk);
        dense = T.fact_true("pk_dense"); base = T.fact_i64("pk_base", 0);
        if (T.fact("order") != pk) die("%s is not sorted by its key", T.name.c_str());
    }
    int32_t operator()(int64_t k) const {
        if (dense) { uint64_t d = (uint64_t)(k - base); return d < (uint64_t)n ? (int32_t)d : -1; }
        int64_t lo = 0, hi = n;
        while (lo < hi) { int64_t m = (lo + hi) / 2; if (key->get(m) < k) lo = m + 1; else hi = m; }
        return (lo < n && key->get(lo) == k) ? (int32_t)lo : -1;
    }
};

// ------------------------------------------------------------------------------------------------
// exceptions (non-canonical spellings; never produced by DuckDB-written batches, kept for completeness)
// ------------------------------------------------------------------------------------------------
struct ExcLine { string col; int64_t row; string text; };
static vector<ExcLine> read_exc(const string& t) {
    vector<ExcLine> v;
    FILE* f = fopen((STORE + "/" + t + "/exceptions.txt").c_str(), "r");
    if (!f) return v;
    char buf[65536];
    while (fgets(buf, sizeof buf, f)) {
        string l(buf, strcspn(buf, "\n"));
        size_t a = l.find(' '), b = l.find(' ', a + 1);
        if (a == string::npos || b == string::npos) continue;
        v.push_back({l.substr(0, a), strtoll(l.c_str() + a + 1, nullptr, 10), l.substr(b + 1)});
    }
    fclose(f);
    return v;
}
static vector<ExcLine> final_exc(const string& t, const vector<Seg>& S, const Parsed& P, const vector<int64_t>& inv_new) {
    vector<ExcLine> out;
    for (auto& x : read_exc(t)) { int64_t r = map_row(S, x.row, true); if (r >= 0) out.push_back({x.col, r, x.text}); }
    const TableDef& def = tdef(t);
    for (auto& x : P.exc) out.push_back({def.cols[x.col].name, map_row(S, inv_new[x.row], false), x.text});
    return out;
}
static void write_exc(const string& t, const vector<ExcLine>& E) {
    if (E.empty()) { remove_file(t + "/exceptions.txt"); return; }
    string s; for (auto& x : E) s += x.col + " " + to_string(x.row) + " " + x.text + "\n";
    put_file(t + "/exceptions.txt", s.data(), s.size());
}

// ------------------------------------------------------------------------------------------------
// main
// ------------------------------------------------------------------------------------------------
struct KeySet {   // open addressing int64 set
    vector<int64_t> k; vector<uint8_t> u; uint64_t mask = 0;
    explicit KeySet(size_t n) { size_t c = 16; while (c < 2 * n + 16) c <<= 1; k.assign(c, 0); u.assign(c, 0); mask = c - 1; }
    static uint64_t h(int64_t x) { uint64_t z = (uint64_t)x * 0x9E3779B97F4A7C15ull; return z ^ (z >> 29); }
    bool insert(int64_t x) { uint64_t j = h(x) & mask; while (u[j]) { if (k[j] == x) return false; j = (j + 1) & mask; } u[j] = 1; k[j] = x; return true; }
    bool has(int64_t x) const { uint64_t j = h(x) & mask; while (u[j]) { if (k[j] == x) return true; j = (j + 1) & mask; } return false; }
};

static int otype_of(const adb::Column& c) {
    if (c.enc == adb::Enc::Int) return c.width;
    if (c.enc == adb::Enc::Char1) return -1;
    if (c.enc == adb::Enc::Dict) return c.width == 1 ? -1 : -2;
    die("column %s is not integer-like", c.name.c_str());
}

int main(int argc, char** argv) {
    if (argc != 4) { fprintf(stderr, "usage: %s <store_dir> <batch_dir> <num_threads>\n", argv[0]); return 2; }
    STORE = argv[1]; string BATCH = argv[2]; NT = max(1, atoi(argv[3]));
    TSTART = TLAST = chrono::steady_clock::now();
    VERBOSE = getenv("ADB_VERBOSE") != nullptr;
    DO_SYNC = getenv("ADB_NOSYNC") == nullptr;
    USE_MMAP_WRITE = getenv("ADB_PWRITE") == nullptr;
    POOL.start(NT - 1);

    // ---------------- old store and batch
    string old_catalog;
    { FILE* f = fopen((STORE + "/catalog.txt").c_str(), "r"); if (!f) die("no catalog"); char b[65536]; size_t r; while ((r = fread(b, 1, sizeof b, f)) > 0) old_catalog.append(b, r); fclose(f); }
    adb::Store ST(STORE);
    const adb::Table& O = ST.table("orders");
    const adb::Table& L = ST.table("lineitem");
    if (!O.fact_true("li_offsets") || !L.fact_true("clustered_by_order")) die("store has lineitems without order: not supported");
    if (O.fact("order") != "o_orderdate,o_orderkey" || L.fact("order") != "l_orderkey_row,l_linenumber") die("unexpected row order");
    auto PO = parse_file(BATCH + "/orders.ins.tbl", tdef("orders"));
    auto PL = parse_file(BATCH + "/lineitem.ins.tbl", tdef("lineitem"));
    vector<int64_t> dkeys = read_keys(BATCH + "/orders.del.keys");
    sort(dkeys.begin(), dkeys.end()); dkeys.erase(unique(dkeys.begin(), dkeys.end()), dkeys.end());
    phase("read batch, open store");
    if (PO->n == 0 && PL->n == 0 && dkeys.empty()) { fprintf(stderr, "apply: empty batch, store unchanged\n"); POOL.shutdown(); return 0; }

    const int64_t no = O.rows, ni = PO->n, nli = PL->n;
    const adb::Column& okc = O.col("o_orderkey");
    const adb::Column& odc = O.col("o_orderdate");
    const int32_t* lio = O.col("li_offsets").data<int32_t>();
    const int iok = PO->idx("o_orderkey"), iod = PO->idx("o_orderdate");

    // ---------------- deleted rows (scan of o_orderkey) and key checks
    KeySet dset(dkeys.size()), iset(ni);
    for (auto k : dkeys) dset.insert(k);
    bool new_keys_unique = true;
    for (int64_t i = 0; i < ni; i++) if (!iset.insert(PO->ival(iok, i))) new_keys_unique = false;
    vector<int64_t> drows; bool ins_collide = false;
    {
        int64_t np = nparts(no);
        vector<vector<int64_t>> found(np); vector<uint8_t> coll(np, 0);
        par(np, [&](int64_t p) {
            int64_t b = no * p / np, e = no * (p + 1) / np;
            vector<int64_t> buf(4096);
            for (int64_t s = b; s < e; s += 4096) {
                int64_t m = min<int64_t>(4096, e - s);
                okc.decode(s, m, buf.data());
                for (int64_t i = 0; i < m; i++) {
                    if (dset.has(buf[i])) found[p].push_back(s + i);
                    else if (ni && iset.has(buf[i])) coll[p] = 1;
                }
            }
        });
        for (int64_t p = 0; p < np; p++) { drows.insert(drows.end(), found[p].begin(), found[p].end()); ins_collide |= coll[p]; }
    }
    if ((int64_t)drows.size() != (int64_t)dkeys.size()) die("%zu delete keys, %zu matching orders: inconsistent batch", dkeys.size(), drows.size());
    if (ins_collide) die("an inserted order key already exists: inconsistent batch");
    if (!new_keys_unique) die("duplicate inserted order keys");
    phase("deleted rows located");

    // ---------------- orders merge plan
    vector<int64_t> nop(ni);   // final new order j -> batch row
    for (int64_t i = 0; i < ni; i++) nop[i] = i;
    sort(nop.begin(), nop.end(), [&](int64_t a, int64_t b) {
        int64_t da = PO->ival(iod, a), db = PO->ival(iod, b);
        return da < db || (da == db && PO->ival(iok, a) < PO->ival(iok, b));
    });
    vector<int64_t> inv_nop(ni); for (int64_t j = 0; j < ni; j++) inv_nop[nop[j]] = j;
    vector<int64_t> insp(ni);
    for (int64_t j = 0; j < ni; j++) {
        int64_t d = PO->ival(iod, nop[j]), k = PO->ival(iok, nop[j]);
        int64_t lo = 0, hi = no;
        while (lo < hi) { int64_t m = (lo + hi) / 2; if (odc.get(m) < d) lo = m + 1; else hi = m; }
        int64_t a = lo; hi = no;
        while (lo < hi) { int64_t m = (lo + hi) / 2; if (odc.get(m) <= d) lo = m + 1; else hi = m; }
        int64_t b = lo; lo = a; hi = b;
        while (lo < hi) { int64_t m = (lo + hi) / 2; if (okc.get(m) < k) lo = m + 1; else hi = m; }
        insp[j] = lo;
    }
    vector<Seg> OS;
    {
        int64_t pos = 0, dst = 0; size_t ii = 0, di = 0;
        for (;;) {
            int64_t nxi = ii < (size_t)ni ? insp[ii] : INT64_MAX, nxd = di < drows.size() ? drows[di] : INT64_MAX;
            int64_t nx = min({nxi, nxd, no});
            if (nx > pos) { push_seg(OS, dst, nx - pos, pos, true); dst += nx - pos; pos = nx; }
            if (nxi == pos) { size_t j0 = ii; while (ii < (size_t)ni && insp[ii] == pos) ii++; push_seg(OS, dst, (int64_t)(ii - j0), (int64_t)j0, false); dst += (int64_t)(ii - j0); continue; }
            if (nxd == pos) { pos++; di++; continue; }
            if (pos >= no) break;
        }
    }
    const int64_t no2 = no - (int64_t)drows.size() + ni;

    // ---------------- new lineitems: grouped by new order (final new order), sorted by linenumber
    const int ilok = PL->idx("l_orderkey"), illn = PL->idx("l_linenumber");
    vector<int64_t> nli_off(ni + 1, 0), nlp(nli);
    {
        unordered_map<int64_t, int64_t> key2j; key2j.reserve(ni * 2 + 1);
        for (int64_t j = 0; j < ni; j++) key2j[PO->ival(iok, nop[j])] = j;
        vector<int64_t> grp(nli);
        for (int64_t r = 0; r < nli; r++) {
            auto it = key2j.find(PL->ival(ilok, r));
            if (it == key2j.end()) die("inserted lineitem of order %ld which is not an inserted order", (long)PL->ival(ilok, r));
            grp[r] = it->second; nli_off[it->second + 1]++;
        }
        for (int64_t j = 0; j < ni; j++) nli_off[j + 1] += nli_off[j];
        for (int64_t r = 0; r < nli; r++) nlp[r] = r;
        stable_sort(nlp.begin(), nlp.end(), [&](int64_t a, int64_t b) {
            return grp[a] < grp[b] || (grp[a] == grp[b] && PL->ival(illn, a) < PL->ival(illn, b));
        });
    }
    vector<int64_t> inv_nlp(nli); for (int64_t t = 0; t < nli; t++) inv_nlp[nlp[t]] = t;

    // ---------------- lineitem segments and final li_offsets
    vector<Seg> LS;
    vector<int64_t> F(no2 + 1);
    {
        int64_t ld = 0;
        for (auto& g : OS) {
            int64_t a = g.old ? lio[g.src] : nli_off[g.src], b = g.old ? lio[g.src + g.len] : nli_off[g.src + g.len];
            for (int64_t t = 0; t < g.len; t++) F[g.dst + t] = (g.old ? lio[g.src + t] : nli_off[g.src + t]) - a + ld;
            push_seg(LS, ld, b - a, a, g.old);
            ld += b - a;
        }
        F[no2] = ld;
    }
    const int64_t nl2 = F[no2];
    phase("merge plan");

    // ---------------- lineitem facts that need both tables: spreads and (order, linenumber) uniqueness
    array<int64_t, 8> spread{INT64_MAX, INT64_MIN, INT64_MAX, INT64_MIN, INT64_MAX, INT64_MIN, INT64_MAX, INT64_MIN};
    bool li_dup = false;
    {
        const adb::Column &sdc = L.col("l_shipdate"), &cdc = L.col("l_commitdate"), &rdc = L.col("l_receiptdate"), &lnc = L.col("l_linenumber");
        // old kept orders, split into tasks of ~64K lineitems
        struct Task { int64_t r0, r1; };
        vector<Task> tasks;
        for (auto& g : OS) if (g.old) for (int64_t r = g.src; r < g.src + g.len; r += 16384) tasks.push_back({r, min(g.src + g.len, r + 16384)});
        vector<array<int64_t, 8>> part(tasks.size());
        vector<uint8_t> pdup(tasks.size(), 0);
        par((int64_t)tasks.size(), [&](int64_t ti) {
            array<int64_t, 8> a{INT64_MAX, INT64_MIN, INT64_MAX, INT64_MIN, INT64_MAX, INT64_MIN, INT64_MAX, INT64_MIN};
            bool dd = false;
            static thread_local vector<int64_t> sd, cd, rd, ln;
            for (int64_t r = tasks[ti].r0; r < tasks[ti].r1; r++) {
                int64_t o = odc.get(r), j0 = lio[r], j1 = lio[r + 1], m = j1 - j0;
                if (!m) continue;
                if ((int64_t)sd.size() < m) { sd.resize(m); cd.resize(m); rd.resize(m); ln.resize(m); }
                sdc.decode(j0, m, sd.data()); cdc.decode(j0, m, cd.data()); rdc.decode(j0, m, rd.data()); lnc.decode(j0, m, ln.data());
                for (int64_t i = 0; i < m; i++) {
                    int64_t x = sd[i] - o, y = cd[i] - o, z = rd[i] - o, w = rd[i] - sd[i];
                    a[0] = min(a[0], x); a[1] = max(a[1], x); a[2] = min(a[2], y); a[3] = max(a[3], y);
                    a[4] = min(a[4], z); a[5] = max(a[5], z); a[6] = min(a[6], w); a[7] = max(a[7], w);
                    if (i) dd |= ln[i] == ln[i - 1];
                }
            }
            part[ti] = a; pdup[ti] = dd;
        });
        for (size_t ti = 0; ti < tasks.size(); ti++) { for (int k = 0; k < 8; k += 2) { spread[k] = min(spread[k], part[ti][k]); spread[k + 1] = max(spread[k + 1], part[ti][k + 1]); } li_dup |= pdup[ti]; }
        const int isd = PL->idx("l_shipdate"), icd = PL->idx("l_commitdate"), ird = PL->idx("l_receiptdate");
        for (int64_t j = 0; j < ni; j++) {
            int64_t o = PO->ival(iod, nop[j]);
            for (int64_t t = nli_off[j]; t < nli_off[j + 1]; t++) {
                int64_t r = nlp[t];
                int64_t sd = PL->ival(isd, r), cd = PL->ival(icd, r), rd = PL->ival(ird, r);
                int64_t x = sd - o, y = cd - o, z = rd - o, w = rd - sd;
                spread[0] = min(spread[0], x); spread[1] = max(spread[1], x); spread[2] = min(spread[2], y); spread[3] = max(spread[3], y);
                spread[4] = min(spread[4], z); spread[5] = max(spread[5], z); spread[6] = min(spread[6], w); spread[7] = max(spread[7], w);
                if (t > nli_off[j]) li_dup |= PL->ival(illn, r) == PL->ival(illn, nlp[t - 1]);
            }
        }
    }
    // orders key uniqueness: old keys (fact), new keys unique and not colliding (checked above)
    bool o_unique = O.fact_true("pk_unique");
    if (!o_unique) {   // re-verify on the final keys (only if the old store had duplicate keys)
        vector<int64_t> keys; keys.reserve(no2);
        for (auto& g : OS) for (int64_t t = 0; t < g.len; t++) keys.push_back(g.old ? okc.get(g.src + t) : PO->ival(iok, nop[g.src + t]));
        sort(keys.begin(), keys.end()); o_unique = adjacent_find(keys.begin(), keys.end()) == keys.end();
    }
    phase("facts (spreads, keys)");

    // ---------------- exceptions
    vector<ExcLine> oexc = final_exc("orders", OS, *PO, inv_nop), lexc = final_exc("lineitem", LS, *PL, inv_nlp);
    auto canon = [](const vector<ExcLine>& E, const string& c) { for (auto& x : E) if (x.col == c) return string(" canonical=0"); return string(); };

    // ---------------- columns of a table
    auto do_table = [&](const string& t, const adb::Table& T, Parsed& P, const vector<int64_t>& perm, const vector<Seg>& S, int64_t n,
                        const vector<ExcLine>& E, vector<string>& lines) {
        const TableDef& def = tdef(t);
        for (size_t k = 0; k < def.cols.size(); k++) {
            const ColDef& d = def.cols[k];
            const adb::Column& oc = T.col(d.name);
            string rel = t + "/" + d.name;
            int64_t m = (int64_t)perm.size();
            if (d.t == STR) {
                StrCtx C{t, &d, n, &oc, &S, {}};
                C.ns.resize(m); for (int64_t j = 0; j < m; j++) C.ns[j] = P.sv((int)k, perm[j]);
                lines.push_back(process_str(C));
            } else {
                vector<int64_t> nv(m);
                for (int64_t j = 0; j < m; j++) nv[j] = P.ival((int)k, perm[j]);
                Fill f = merge_fill(oc.values, otype_of(oc), nullptr, nv.data(), S);
                if (d.t == CHAR1) lines.push_back(process_char1(t, d, n, f));
                else {
                    int64_t emin = INT64_MAX, emax = INT64_MIN;
                    if (oc.n > 0) { emin = oc.min; emax = oc.max; }
                    for (auto v : nv) { emin = min(emin, v); emax = max(emax, v); }
                    if (emin > emax) emin = emax = 0;
                    IntRes I = process_int(rel, n, f, emin, emax, 0);
                    string cs = canon(E, d.name);
                    lines.push_back(int_line("col", t, d.name, d.sql, n, I, d.t == DEC ? " scale=2" + cs : cs));
                }
            }
            phase(("    " + rel).c_str());
        }
    };
    // rowid column of a table: old values copied, new values looked up
    auto do_rowid = [&](const string& t, const adb::Table& T, const string& name, const vector<int64_t>& nv, const vector<Seg>& S, int64_t n,
                        const string& extra, bool& valid) {
        const adb::Column& oc = T.col(name);
        Fill f = merge_fill(oc.values, otype_of(oc), nullptr, nv.data(), S);
        int64_t emin = INT64_MAX, emax = INT64_MIN;
        if (oc.n > 0) { emin = oc.min; emax = oc.max; }
        for (auto v : nv) { emin = min(emin, v); emax = max(emax, v); }
        if (emin > emax) emin = emax = 0;
        IntRes I = process_int(t + "/" + name, n, f, emin, emax, 4);
        valid = n == 0 || I.mn >= 0;
        phase(("    " + t + "/" + name).c_str());
        return int_line("rowid", t, name, "ROWID", n, I, extra);
    };

    // ================= orders
    vector<string> ocols, orow, oaux, ofacts;
    do_table("orders", O, *PO, nop, OS, no2, oexc, ocols);
    PkLookup CUST(ST.table("customer"), "c_custkey");
    bool v_cust;
    {
        vector<int64_t> nv(ni); int ic = PO->idx("o_custkey");
        for (int64_t j = 0; j < ni; j++) nv[j] = CUST(PO->ival(ic, nop[j]));
        orow.push_back(do_rowid("orders", O, "o_custkey_row", nv, OS, no2, " ref=customer fk=o_custkey", v_cust));
    }
    {
        const int64_t* fp = F.data();
        Fill f = [fp](int64_t a, int64_t len, int64_t* o) { memcpy(o, fp + a, (size_t)len * 8); };
        IntRes I = process_int("orders/li_offsets", no2 + 1, f, 0, max<int64_t>(nl2, 0), 4);
        oaux.push_back(int_line("aux", "orders", "li_offsets", "OFFSETS", no2 + 1, I, " ref=lineitem"));
        phase("    orders/li_offsets");
    }
    write_exc("orders", oexc);

    // ================= lineitem
    vector<string> lcols, lrow;
    do_table("lineitem", L, *PL, nlp, LS, nl2, lexc, lcols);
    bool v_ok, v_part, v_supp, v_ps;
    {
        const int64_t* fp = F.data(); int64_t n_o = no2;
        Fill f = [fp, n_o](int64_t a, int64_t len, int64_t* o) {
            int64_t r = upper_bound(fp, fp + n_o + 1, a) - fp - 1;
            for (int64_t i = 0; i < len; i++) { while (fp[r + 1] <= a + i) r++; o[i] = r; }
        };
        IntRes I = process_int("lineitem/l_orderkey_row", nl2, f, 0, max<int64_t>(no2 - 1, 0), 4);
        v_ok = true;
        lrow.push_back(int_line("rowid", "lineitem", "l_orderkey_row", "ROWID", nl2, I, " ref=orders fk=l_orderkey"));
        phase("    lineitem/l_orderkey_row");
    }
    PkLookup PART(ST.table("part"), "p_partkey"), SUPP(ST.table("supplier"), "s_suppkey");
    {
        int ip = PL->idx("l_partkey"), is = PL->idx("l_suppkey");
        vector<int64_t> pr(nli), sr(nli), psr(nli);
        const adb::Table& PS = ST.table("partsupp");
        const adb::Column& pss = PS.col("ps_suppkey");
        const int32_t* pso = ST.table("part").col("ps_offsets").data<int32_t>();
        int64_t npart = ST.table("part").rows;
        for (int64_t t = 0; t < nli; t++) {
            int64_t r = nlp[t];
            pr[t] = PART(PL->ival(ip, r)); sr[t] = SUPP(PL->ival(is, r));
            int64_t res = -1, p = pr[t];
            if (p >= 0 && p < npart) {
                int64_t s = PL->ival(is, r); int32_t lo = pso[p], hi = pso[p + 1];
                while (lo < hi) { int32_t m = lo + (hi - lo) / 2; if (pss.get(m) < s) lo = m + 1; else hi = m; }
                if (lo < pso[p + 1] && pss.get(lo) == s) res = lo;
            }
            psr[t] = res;
        }
        lrow.push_back(do_rowid("lineitem", L, "l_partkey_row", pr, LS, nl2, " ref=part fk=l_partkey", v_part));
        lrow.push_back(do_rowid("lineitem", L, "l_suppkey_row", sr, LS, nl2, " ref=supplier fk=l_suppkey", v_supp));
        lrow.push_back(do_rowid("lineitem", L, "l_partsupp_row", psr, LS, nl2, " ref=partsupp fk=l_partkey,l_suppkey", v_ps));
    }
    write_exc("lineitem", lexc);

    // ---------------- catalog
    string cat;
    {
        size_t p = old_catalog.find("\ntable orders ");
        if (p == string::npos) die("catalog: no orders table");
        cat = old_catalog.substr(0, p + 1);
        // anything after the lineitem block (other tables) is kept
        string tail;
        size_t q = old_catalog.find("\ntable lineitem ");
        if (q == string::npos || q < p) die("catalog: unexpected table order");
        size_t r = old_catalog.find("\ntable ", q + 1);
        if (r != string::npos) tail = old_catalog.substr(r + 1);
        auto F1 = [](const string& t, const string& k, const string& v) { return "fact " + t + " " + k + "=" + v; };
        // orders
        cat += "table orders rows=" + to_string(no2) + " block=" + to_string(BLOCK) + "\n";
        for (auto& l : ocols) cat += l + "\n";
        for (auto& l : orow) cat += l + "\n";
        for (auto& l : oaux) cat += l + "\n";
        ofacts = {F1("orders", "fk_valid.o_custkey", to_string((int)v_cust)), F1("orders", "fk_rowid.o_custkey", "o_custkey_row"),
                  F1("orders", "exceptions", to_string(oexc.size())), F1("orders", "order", "o_orderdate,o_orderkey"),
                  F1("orders", "order_created", "1"), F1("orders", "pk", "o_orderkey"),
                  F1("orders", "pk_unique", to_string((int)o_unique)), F1("orders", "pk_dense", no2 == 0 ? "1" : "0")};
        if (no2 == 0) ofacts.push_back(F1("orders", "pk_base", "0"));
        ofacts.push_back(F1("orders", "li_offsets", "1"));
        for (auto& l : ofacts) cat += l + "\n";
        if (!oexc.empty()) cat += "exceptions orders orders/exceptions.txt\n";
        // lineitem
        cat += "table lineitem rows=" + to_string(nl2) + " block=" + to_string(BLOCK) + "\n";
        for (auto& l : lcols) cat += l + "\n";
        for (auto& l : lrow) cat += l + "\n";
        vector<string> lf = {F1("lineitem", "fk_valid.l_orderkey", to_string((int)v_ok)), F1("lineitem", "fk_rowid.l_orderkey", "l_orderkey_row"),
                             F1("lineitem", "fk_valid.l_partkey", to_string((int)v_part)), F1("lineitem", "fk_rowid.l_partkey", "l_partkey_row"),
                             F1("lineitem", "fk_valid.l_suppkey", to_string((int)v_supp)), F1("lineitem", "fk_rowid.l_suppkey", "l_suppkey_row"),
                             F1("lineitem", "fk_valid.l_partkey,l_suppkey", to_string((int)v_ps)),
                             F1("lineitem", "fk_rowid.l_partkey,l_suppkey", "l_partsupp_row"),
                             F1("lineitem", "exceptions", to_string(lexc.size()))};
        if (nl2) {
            auto sp = [&](int k) { return to_string(spread[k]) + "," + to_string(spread[k + 1]); };
            lf.push_back(F1("lineitem", "spread.l_shipdate-o_orderdate", sp(0)));
            lf.push_back(F1("lineitem", "spread.l_commitdate-o_orderdate", sp(2)));
            lf.push_back(F1("lineitem", "spread.l_receiptdate-o_orderdate", sp(4)));
            lf.push_back(F1("lineitem", "spread.l_receiptdate-l_shipdate", sp(6)));
        }
        for (auto& s : {F1("lineitem", "order", "l_orderkey_row,l_linenumber"), F1("lineitem", "order_created", "1"),
                        F1("lineitem", "pk", "l_orderkey,l_linenumber"), F1("lineitem", "pk_unique", to_string((int)!li_dup)),
                        F1("lineitem", "pk_dense", "0"), F1("lineitem", "clustered_by_order", "1")}) lf.push_back(s);
        for (auto& l : lf) cat += l + "\n";
        if (!lexc.empty()) cat += "exceptions lineitem lineitem/exceptions.txt\n";
        cat += tail;
    }
    put_file("catalog.txt", cat.data(), cat.size());
    phase("catalog");
    finish_files();
    phase("fsync");
    POOL.shutdown();
    double s = chrono::duration<double>(chrono::steady_clock::now() - TSTART).count();
    fprintf(stderr, "apply: +%ld orders (+%ld lineitems), -%zu orders; %ld orders, %ld lineitems; %ld files written (%.1f MB), %ld unchanged; %.3f s\n",
            (long)ni, (long)nli, drows.size(), (long)no2, (long)nl2, (long)FILES_WRITTEN, BYTES_WRITTEN / 1e6, (long)FILES_SAME, s);
    if (VERBOSE) fprintf(stderr, "apply: %.3f s in put_file (compare + write)\n", T_PUT);
    if (getenv("ADB_LIST")) { for (auto& w : WRITTEN) fprintf(stderr, "  written: %s\n", w.c_str()); for (auto& w : UNCHANGED) fprintf(stderr, "  same: %s\n", w.c_str()); }
    return 0;
}
