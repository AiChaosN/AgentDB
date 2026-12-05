// load.cpp -- builds an AgentDB pump store from the 4 raw .tbl files.
//   ./load <csv_dir> <store_dir> <num_threads>
// Layout / encodings / facts: see CATALOG.md.  Reader: store.h.
#include "store.h"

#include <array>
#include <condition_variable>
#include <functional>
#include <mutex>
#include <sys/time.h>

using namespace std;

// ------------------------------------------------------------------------------------------------
// Schema (from DATA_PUMPS.md -- the contract; only the schema is hard-coded, never data properties)
// ------------------------------------------------------------------------------------------------
enum K { KI, KD, KT, KS, KC };  // int, decimal(.,2), date, varchar, char(1)
struct ColDef { const char* name; const char* type; K kind; int tw; };  // tw: temp width for numerics (4/8)
struct TabDef { const char* name; vector<ColDef> cols; vector<int> sortkey; };

static const vector<TabDef> SCHEMA = {
    {"site",
     {{"s_id", "BIGINT", KI, 8}, {"s_name", "VARCHAR(30)", KS, 0}, {"s_region", "VARCHAR(16)", KS, 0},
      {"s_soil", "CHAR(1)", KC, 0}, {"s_elev_m", "INTEGER", KI, 4}, {"s_opened", "DATE", KT, 4}},
     {0}},
    {"pump",
     {{"p_id", "BIGINT", KI, 8}, {"p_site", "BIGINT", KI, 8}, {"p_model", "VARCHAR(16)", KS, 0},
      {"p_rated_kw", "DECIMAL(8,2)", KD, 4}, {"p_installed", "DATE", KT, 4}, {"p_fw", "VARCHAR(12)", KS, 0}},
     {0}},
    {"reading",
     {{"r_id", "BIGINT", KI, 8}, {"r_pump", "BIGINT", KI, 8}, {"r_day", "DATE", KT, 4},
      {"r_minute", "SMALLINT", KI, 4}, {"r_flow", "DECIMAL(10,2)", KD, 8}, {"r_pressure", "DECIMAL(9,2)", KD, 4},
      {"r_power", "INTEGER", KI, 4}, {"r_state", "CHAR(1)", KC, 0}, {"r_note", "VARCHAR(40)", KS, 0}},
     {2, 0}},  // reading is stored sorted by (r_day, r_id)
    {"service",
     {{"v_id", "BIGINT", KI, 8}, {"v_pump", "BIGINT", KI, 8}, {"v_day", "DATE", KT, 4},
      {"v_kind", "VARCHAR(12)", KS, 0}, {"v_cost", "DECIMAL(10,2)", KD, 8}, {"v_tech", "VARCHAR(24)", KS, 0}},
     {0}},
};

static const uint64_t BLOCK = 65536;       // zone-map block size (rows)
static const uint32_t DICT_CAP = 65536;    // max dictionary size (codes fit uint16)

// ------------------------------------------------------------------------------------------------
// Utilities: timing, thread pool, big buffers, output files
// ------------------------------------------------------------------------------------------------
static double now() { struct timeval tv; gettimeofday(&tv, nullptr); return tv.tv_sec + tv.tv_usec * 1e-6; }
static bool g_verbose = getenv("LOAD_VERBOSE") != nullptr;
static double g_t0;
static void tlog(const char* what) { if (g_verbose) fprintf(stderr, "[%7.3f] %s\n", now() - g_t0, what); }

[[noreturn]] static void die(const string& m) { fprintf(stderr, "load: %s\n", m.c_str()); exit(1); }

struct Pool {
    int T;
    vector<thread> th;
    mutex m;
    condition_variable cv, done_cv;
    function<void(int)> job;
    uint64_t gen = 0;
    int running = 0;
    bool stop = false;
    explicit Pool(int T_) : T(T_) {
        for (int t = 1; t < T; t++) th.emplace_back([this, t] { loop(t); });
    }
    ~Pool() {
        { lock_guard<mutex> l(m); stop = true; }
        cv.notify_all();
        for (auto& x : th) x.join();
    }
    void loop(int tid) {
        uint64_t seen = 0;
        for (;;) {
            {
                unique_lock<mutex> l(m);
                cv.wait(l, [&] { return stop || gen != seen; });
                if (stop) return;
                seen = gen;
            }
            job(tid);
            {
                lock_guard<mutex> l(m);
                if (--running == 0) done_cv.notify_one();
            }
        }
    }
    void run(function<void(int)> f) {
        if (T == 1) { f(0); return; }
        {
            lock_guard<mutex> l(m);
            job = std::move(f);
            gen++;
            running = T - 1;
        }
        cv.notify_all();
        job(0);
        unique_lock<mutex> l(m);
        done_cv.wait(l, [&] { return running == 0; });
    }
};
static Pool* g_pool;
static int g_T;

// f(item, tid) for item in [0,n), dynamic scheduling
template <class F> static void pfor(size_t n, F&& f) {
    if (n == 0) return;
    if (n == 1 || g_T == 1) { for (size_t i = 0; i < n; i++) f(i, 0); return; }
    atomic<size_t> next{0};
    g_pool->run([&](int tid) {
        size_t i;
        while ((i = next.fetch_add(1, memory_order_relaxed)) < n) f(i, tid);
    });
}

struct Buf {  // anonymous huge-page-advised memory
    void* p = nullptr;
    size_t n = 0;
    Buf() = default;
    explicit Buf(size_t bytes) { alloc(bytes); }
    Buf(const Buf&) = delete;
    Buf& operator=(const Buf&) = delete;
    Buf(Buf&& o) noexcept : p(o.p), n(o.n) { o.p = nullptr; o.n = 0; }
    Buf& operator=(Buf&& o) noexcept { release(); p = o.p; n = o.n; o.p = nullptr; o.n = 0; return *this; }
    ~Buf() { release(); }
    void alloc(size_t bytes) {
        release();
        n = bytes;
        if (!bytes) return;
        p = mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        if (p == MAP_FAILED) die("out of memory");
        madvise(p, bytes, MADV_HUGEPAGE);
    }
    void release() { if (p) munmap(p, n); p = nullptr; n = 0; }
    template <class T> T* as() const { return (T*)p; }
};

static void write_file(const string& path, const void* data, size_t bytes) {
    int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) die("cannot create " + path);
    const char* p = (const char*)data;
    while (bytes) {
        ssize_t w = ::write(fd, p, min<size_t>(bytes, 1u << 30));
        if (w <= 0) die("write " + path);
        p += w; bytes -= (size_t)w;
    }
    ::close(fd);
}

// Output files are filled in memory (anonymous pages) and written by flush_outputs() at the end of each table,
// several files in parallel (writing through MAP_SHARED file mappings was much slower).
struct Pending { string path; Buf buf; size_t size; };
static vector<Pending> g_pending;
struct OutMap {  // new zero-filled output buffer of `bytes`
    void* p = nullptr;
    OutMap(const string& path, size_t bytes) {
        Buf b(bytes);
        p = b.p;
        g_pending.push_back(Pending{path, std::move(b), bytes});
    }
    template <class T> T* as() const { return (T*)p; }
};
static void output_buf(const string& path, Buf&& b, size_t bytes) {  // write b[0..bytes) as a file (zero copy)
    if (b.n < bytes) die("internal: output buffer too small");
    g_pending.push_back(Pending{path, std::move(b), bytes});
}
static void flush_outputs() {
    pfor(g_pending.size(), [&](size_t i, int) { write_file(g_pending[i].path, g_pending[i].buf.p, g_pending[i].size); });
    g_pending.clear();
}

static inline uint64_t hash_bytes(const char* p, uint32_t n) {
    uint64_t h = 0x9E3779B97F4A7C15ull ^ ((uint64_t)n * 0xff51afd7ed558ccdull);
    while (n >= 8) {
        uint64_t x;
        memcpy(&x, p, 8);
        h = (h ^ x) * 0xbf58476d1ce4e5b9ull;
        h ^= h >> 31;
        p += 8; n -= 8;
    }
    uint64_t x = 0;
    for (uint32_t i = 0; i < n; i++) x |= (uint64_t)(uint8_t)p[i] << (8 * i);
    h = (h ^ x) * 0x94d049bb133111ebull;
    h ^= h >> 29;
    h *= 0xbf58476d1ce4e5b9ull;
    h ^= h >> 32;
    return h;
}

// open-addressing string -> code map (strings referenced, not copied)
struct SDict {
    vector<uint32_t> slot;  // code+1, 0 = empty
    vector<const char*> kp;
    vector<uint32_t> kn;
    vector<uint64_t> kh;
    uint64_t mask = 0;
    void init(size_t cap = 256) { slot.assign(cap, 0); mask = cap - 1; kp.clear(); kn.clear(); kh.clear(); }
    size_t size() const { return kp.size(); }
    void grow() {
        size_t cap = slot.size() * 2;
        slot.assign(cap, 0);
        mask = cap - 1;
        for (uint32_t c = 0; c < kp.size(); c++) {
            uint64_t i = kh[c] & mask;
            while (slot[i]) i = (i + 1) & mask;
            slot[i] = c + 1;
        }
    }
    uint32_t insert(const char* p, uint32_t n, uint64_t h) {
        uint64_t i = h & mask;
        for (;;) {
            uint32_t s = slot[i];
            if (!s) break;
            uint32_t c = s - 1;
            if (kh[c] == h && kn[c] == n && memcmp(kp[c], p, n) == 0) return c;
            i = (i + 1) & mask;
        }
        uint32_t c = (uint32_t)kp.size();
        slot[i] = c + 1;
        kp.push_back(p); kn.push_back(n); kh.push_back(h);
        if (kp.size() * 2 > slot.size()) grow();
        return c;
    }
};

// ------------------------------------------------------------------------------------------------
// Per-table load
// ------------------------------------------------------------------------------------------------
struct Exc { uint64_t row; uint64_t off; uint32_t len; };  // non-canonical numeric spelling (row, raw text in file)
struct CStat {  // per (chunk, column) parse statistics
    int64_t mn = INT64_MAX, mx = INT64_MIN;
    uint32_t minlen = UINT32_MAX, maxlen = 0;
    uint8_t hibits = 0;
    vector<Exc> exc;
    bool dict_on = false;
    SDict dict;
};

struct ColWork {
    const ColDef* def;
    Buf num;     // numerics: int32/int64 per row
    Buf ref;     // strings: (file offset << 16) | len per row
    Buf code;    // strings: dictionary code per row (chunk-local, later global)
    Buf ch;      // char(1)
    atomic<bool> plain{false};
    // global results
    int64_t mn = 0, mx = 0;
    uint32_t minlen = 0, maxlen = 0;
    bool ascii = true;
    vector<Exc> exc;      // sorted by row (final order after the sort step)
    Buf enc;              // final physical array (FOR values / dict codes / char1 bytes), width bytes per row
    int width = 0;
    int64_t fbase = 0;
    bool is_dict = false;
    vector<string> dict;  // sorted
};

static int64_t read_num(const ColWork& c, uint64_t r) {
    return c.def->tw == 8 ? c.num.as<int64_t>()[r] : (int64_t)c.num.as<int32_t>()[r];
}

static string meta_out;  // accumulated meta.txt

static void load_table(const TabDef& td, const string& csv_dir, const string& store_dir) {
    string path = csv_dir + "/" + td.name + ".tbl";
    int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) die("cannot open " + path);
    struct stat st;
    fstat(fd, &st);
    size_t fsz = (size_t)st.st_size;
    const char* base = nullptr;
    if (fsz) {
        base = (const char*)mmap(nullptr, fsz, PROT_READ, MAP_PRIVATE, fd, 0);
        if (base == MAP_FAILED) die("mmap " + path);
        madvise((void*)base, fsz, MADV_WILLNEED);
    }
    ::close(fd);
    if (fsz && base[fsz - 1] != '\n') die(path + ": last line not terminated by \\n");

    // ---- chunking at line boundaries ----
    size_t target = max<size_t>(512 << 10, fsz / ((size_t)g_T * 6) + 1);
    size_t nch_want = max<size_t>(1, fsz / target);
    vector<size_t> bnd{0};
    for (size_t k = 1; k < nch_want; k++) {
        size_t pos = fsz * k / nch_want;
        if (pos <= bnd.back()) continue;
        const char* q = (const char*)memchr(base + pos, '\n', fsz - pos);
        if (!q) break;
        size_t nb = (size_t)(q - base) + 1;
        if (nb > bnd.back() && nb < fsz) bnd.push_back(nb);
    }
    if (fsz > 0) bnd.push_back(fsz);
    size_t nch = bnd.size() - 1;
    if (fsz == 0) nch = 0;

    // ---- pass A: count rows per chunk ----
    vector<uint64_t> crow(nch + 1, 0);
    pfor(nch, [&](size_t k, int) {
        const char* p = base + bnd[k];
        size_t n = bnd[k + 1] - bnd[k];
        uint64_t c = 0;
        for (size_t i = 0; i < n; i++) c += (p[i] == '\n');
        crow[k + 1] = c;
    });
    for (size_t k = 0; k < nch; k++) crow[k + 1] += crow[k];
    const uint64_t N = crow[nch];
    if (N >= (1ull << 32)) die("too many rows");
    tlog("counted");

    const int nc = (int)td.cols.size();
    vector<ColWork> cw(nc);
    for (int c = 0; c < nc; c++) {
        cw[c].def = &td.cols[c];
        K k = td.cols[c].kind;
        if (k == KI || k == KD || k == KT) cw[c].num.alloc(N * td.cols[c].tw);
        if (k == KS) { cw[c].ref.alloc(N * 8); cw[c].code.alloc(N * 4); }
        if (k == KC) cw[c].ch.alloc(N);
    }
    const uint32_t dict_cap = (uint32_t)min<uint64_t>(DICT_CAP, max<uint64_t>(1, N / 2));

    // ---- pass B: parse ----
    vector<vector<CStat>> cs(nch, vector<CStat>(nc));
    pfor(nch, [&](size_t k, int) {
        vector<CStat>& S = cs[k];
        K kinds[16]; int tws[16]; void* nums[16]; uint64_t* refs[16]; uint32_t* codes[16]; uint8_t* chs[16];
        for (int c = 0; c < nc; c++) {
            kinds[c] = td.cols[c].kind; tws[c] = td.cols[c].tw;
            nums[c] = cw[c].num.p; refs[c] = cw[c].ref.as<uint64_t>(); codes[c] = cw[c].code.as<uint32_t>();
            chs[c] = cw[c].ch.as<uint8_t>();
            if (kinds[c] == KS && !cw[c].plain.load(memory_order_relaxed)) { S[c].dict_on = true; S[c].dict.init(); }
        }
        const char* p = base + bnd[k];
        const char* end = base + bnd[k + 1];
        uint64_t r = crow[k];
        while (p < end) {
            for (int c = 0; c < nc; c++) {
                CStat& s = S[c];
                switch (kinds[c]) {
                    case KI: {
                        const char* f0 = p;
                        bool neg = *p == '-';
                        p += neg;
                        const char* d0 = p;
                        int64_t v = 0;
                        while ((unsigned)(*p - '0') < 10) v = v * 10 + (*p++ - '0');
                        if (__builtin_expect((p == d0) | ((p - d0 > 1) & (*d0 == '0')) | (neg & (v == 0)), 0))
                            s.exc.push_back(Exc{r, (uint64_t)(f0 - base), (uint32_t)(p - f0)});
                        if (neg) v = -v;
                        p++;
                        if (tws[c] == 8) ((int64_t*)nums[c])[r] = v; else ((int32_t*)nums[c])[r] = (int32_t)v;
                        s.mn = min(s.mn, v); s.mx = max(s.mx, v);
                        break;
                    }
                    case KD: {
                        const char* f0 = p;
                        bool neg = *p == '-';
                        p += neg;
                        const char* d0 = p;
                        int64_t v = 0;
                        while ((unsigned)(*p - '0') < 10) v = v * 10 + (*p++ - '0');
                        bool bad = (p == d0) | ((p - d0 > 1) & (*d0 == '0'));
                        v = v * 100 + (p[1] - '0') * 10 + (p[2] - '0');
                        p += 3;  // at the delimiter
                        if (__builtin_expect(bad | (neg & (v == 0)), 0))
                            s.exc.push_back(Exc{r, (uint64_t)(f0 - base), (uint32_t)(p - f0)});
                        p++;
                        if (neg) v = -v;
                        if (tws[c] == 8) ((int64_t*)nums[c])[r] = v; else ((int32_t*)nums[c])[r] = (int32_t)v;
                        s.mn = min(s.mn, v); s.mx = max(s.mx, v);
                        break;
                    }
                    case KT: {
                        int64_t v = agentdb::date(p);
                        p += 11;
                        ((int32_t*)nums[c])[r] = (int32_t)v;
                        s.mn = min(s.mn, v); s.mx = max(s.mx, v);
                        break;
                    }
                    case KC: {
                        chs[c][r] = (uint8_t)*p;
                        p += 2;
                        break;
                    }
                    case KS: {
                        const char delim = (c == nc - 1) ? '\n' : '|';
                        const char* s0 = p;
                        uint8_t hb = 0;
                        while (*p != delim) hb |= (uint8_t)*p++;
                        uint32_t len = (uint32_t)(p - s0);
                        p++;
                        s.hibits |= hb;
                        s.minlen = min(s.minlen, len); s.maxlen = max(s.maxlen, len);
                        refs[c][r] = ((uint64_t)(s0 - base) << 16) | len;
                        if (s.dict_on) {
                            codes[c][r] = s.dict.insert(s0, len, hash_bytes(s0, len));
                            if (s.dict.size() > dict_cap) {
                                s.dict_on = false;
                                s.dict.init(1);
                                cw[c].plain.store(true, memory_order_relaxed);
                            }
                        }
                        break;
                    }
                }
            }
            r++;
        }
    });
    tlog("parsed");

    // ---- merge statistics ----
    for (int c = 0; c < nc; c++) {
        ColWork& w = cw[c];
        int64_t mn = INT64_MAX, mx = INT64_MIN;
        uint32_t mnl = UINT32_MAX, mxl = 0;
        uint8_t hb = 0;
        for (size_t k = 0; k < nch; k++) {
            CStat& s = cs[k][c];
            mn = min(mn, s.mn); mx = max(mx, s.mx); mnl = min(mnl, s.minlen); mxl = max(mxl, s.maxlen);
            hb |= s.hibits;
            w.exc.insert(w.exc.end(), s.exc.begin(), s.exc.end());
        }
        if (N == 0) { mn = mx = 0; mnl = mxl = 0; }
        w.mn = mn; w.mx = mx; w.minlen = mnl; w.maxlen = mxl; w.ascii = !(hb & 0x80);
    }

    // ---- global dictionaries ----
    for (int c = 0; c < nc; c++) {
        ColWork& w = cw[c];
        if (w.def->kind != KS) continue;
        if (N == 0) { w.is_dict = true; w.width = 1; continue; }
        if (w.plain.load()) { w.code.release(); continue; }
        SDict g;
        g.init(1024);
        vector<vector<uint32_t>> remap(nch);
        bool ok = true;
        for (size_t k = 0; k < nch && ok; k++) {
            SDict& L = cs[k][c].dict;
            if (!cs[k][c].dict_on) { ok = false; break; }
            remap[k].resize(L.size());
            for (uint32_t i = 0; i < L.size(); i++) {
                remap[k][i] = g.insert(L.kp[i], L.kn[i], L.kh[i]);
                if (g.size() > dict_cap) { ok = false; break; }
            }
        }
        if (!ok) { w.plain.store(true); w.code.release(); continue; }
        // sort the dictionary by memcmp order
        vector<uint32_t> ord(g.size());
        for (uint32_t i = 0; i < ord.size(); i++) ord[i] = i;
        sort(ord.begin(), ord.end(), [&](uint32_t a, uint32_t b) {
            return string_view(g.kp[a], g.kn[a]) < string_view(g.kp[b], g.kn[b]);
        });
        vector<uint32_t> rank(g.size());
        w.dict.resize(g.size());
        for (uint32_t i = 0; i < ord.size(); i++) { rank[ord[i]] = i; w.dict[i].assign(g.kp[ord[i]], g.kn[ord[i]]); }
        for (auto& rm : remap) for (auto& x : rm) x = rank[x];
        const uint32_t* codes = w.code.as<uint32_t>();
        w.width = g.size() <= 256 ? 1 : 2;
        w.enc.alloc(N * w.width);
        pfor(nch, [&](size_t k, int) {
            const uint32_t* rm = remap[k].data();
            if (w.width == 1) { uint8_t* o = w.enc.as<uint8_t>(); for (uint64_t r = crow[k]; r < crow[k + 1]; r++) o[r] = (uint8_t)rm[codes[r]]; }
            else { uint16_t* o = w.enc.as<uint16_t>(); for (uint64_t r = crow[k]; r < crow[k + 1]; r++) o[r] = (uint16_t)rm[codes[r]]; }
        });
        w.code.release();
        w.ref.release();  // dictionary columns never need the raw string references again
        w.is_dict = true;
    }
    cs.clear();
    cs.shrink_to_fit();
    tlog("dicts");

    // ---- FOR parameters (order independent) and narrowing of numeric columns to their final width ----
    for (int c = 0; c < nc; c++) {
        ColWork& w = cw[c];
        K k = w.def->kind;
        if (k == KC) { w.width = 1; continue; }
        if (k != KI && k != KD && k != KT) continue;
        const uint64_t range = (uint64_t)w.mx - (uint64_t)w.mn;
        w.width = range <= 0xFFull ? 1 : range <= 0xFFFFull ? 2 : range <= 0xFFFFFFFFull ? 4 : 8;
        const uint64_t wmax = w.width == 8 ? UINT64_MAX : ((1ull << (8 * w.width)) - 1);
        w.fbase = (w.mn >= 0 && (uint64_t)w.mx <= wmax) ? 0 : w.mn;
        if (N == 0) w.fbase = 0;
    }
    auto narrow = [&](ColWork& w) {  // w.num (logical, wide) -> w.enc (stored = value - fbase, width bytes)
        w.enc.alloc(N * w.width);
        const int64_t fb = w.fbase;
        pfor((N + BLOCK - 1) / BLOCK, [&](size_t g, int) {
            uint64_t lo = g * BLOCK, hi = min(N, lo + BLOCK);
            auto run = [&](auto* v, auto* o) {
                using OT = std::remove_pointer_t<decltype(o)>;
                for (uint64_t r = lo; r < hi; r++) o[r] = (OT)((uint64_t)((int64_t)v[r] - fb));
            };
            auto run2 = [&](auto* v) {
                switch (w.width) {
                    case 1: run(v, w.enc.as<uint8_t>()); break;
                    case 2: run(v, w.enc.as<uint16_t>()); break;
                    case 4: run(v, w.enc.as<uint32_t>()); break;
                    default: run(v, w.enc.as<uint64_t>()); break;
                }
            };
            if (w.def->tw == 8) run2(w.num.as<int64_t>()); else run2(w.num.as<int32_t>());
        });
        w.num.release();
    };
    auto is_key = [&](int c) { for (int x : td.sortkey) if (x == c) return true; return false; };
    for (int c = 0; c < nc; c++) {
        K k = cw[c].def->kind;
        if ((k == KI || k == KD || k == KT) && !is_key(c)) narrow(cw[c]);
    }
    for (int c = 0; c < nc; c++) if (cw[c].def->kind == KC) cw[c].enc = std::move(cw[c].ch);
    tlog("narrowed");

    // ---- sort order: lexicographic by td.sortkey ----
    vector<int> sk = td.sortkey;
    int bits_total = 0;
    vector<int> kbits, kshift(sk.size());
    for (int c : sk) {
        uint64_t range = (uint64_t)cw[c].mx - (uint64_t)cw[c].mn;
        int b = range ? 64 - __builtin_clzll(range) : 0;
        kbits.push_back(b);
        bits_total += b;
    }
    bool composite = bits_total <= 64;
    if (composite) {
        int sh = bits_total;
        for (size_t j = 0; j < sk.size(); j++) { sh -= kbits[j]; kshift[j] = sh; }
    }
    auto keyof = [&](uint64_t r) -> uint64_t {
        uint64_t k = 0;
        for (size_t j = 0; j < sk.size(); j++) {
            const ColWork& w = cw[sk[j]];
            uint64_t v = (uint64_t)(read_num(w, r) - w.mn);
            if (kbits[j]) k |= v << kshift[j];
        }
        return k;
    };
    auto less_rows = [&](uint64_t a, uint64_t b) {  // generic comparison (fallback)
        for (int c : sk) {
            int64_t x = read_num(cw[c], a), y = read_num(cw[c], b);
            if (x != y) return x < y;
        }
        return a < b;
    };
    // is the input already in key order?
    bool in_order = true;
    {
        const size_t nb = (N + BLOCK - 1) / BLOCK;
        vector<uint8_t> ok(nb, 1);
        pfor(nb, [&](size_t b, int) {
            uint64_t lo = b * BLOCK, hi = min(N, lo + BLOCK + 1);  // overlaps next block by one row
            if (composite) {
                uint64_t prev = keyof(lo);
                for (uint64_t r = lo + 1; r < hi; r++) { uint64_t k = keyof(r); if (k < prev) { ok[b] = 0; return; } prev = k; }
            } else {
                for (uint64_t r = lo + 1; r < hi; r++) if (less_rows(r, r - 1)) { ok[b] = 0; return; }
            }
        });
        for (auto x : ok) in_order &= (bool)x;
    }
    tlog(in_order ? "input already in key order" : "input not in key order");

    if (!in_order) {
        // apply(src, esz): reorders a per-row array of esz-byte elements from input order into key order.
        std::function<void(Buf&, size_t)> apply;
        const size_t T = (size_t)g_T;
        Buf scratch;
        struct KI2 { uint64_t k; uint64_t p; };
        Buf arrb, bidb, lpermb, permb;
        vector<uint64_t> hoff, bstart;
        size_t nbk = 0;
        if (composite) {
            // MSD radix partition on the top B key bits (stable), then sort each bucket. Columns are moved with a
            // stable scatter into the buckets (streaming) + a permutation local to each bucket (cache resident).
            const int B = min(10, bits_total);
            const int shift = bits_total - B;
            nbk = (size_t)1 << B;
            arrb.alloc(N * sizeof(KI2));
            KI2* arr = arrb.as<KI2>();
            bidb.alloc(N * 2);
            uint16_t* bid = bidb.as<uint16_t>();
            hoff.assign(T * nbk, 0);
            pfor(T, [&](size_t t, int) {
                uint64_t lo = N * t / T, hi = N * (t + 1) / T;
                uint64_t* h = &hoff[t * nbk];
                for (uint64_t r = lo; r < hi; r++) { uint16_t b = (uint16_t)(keyof(r) >> shift); bid[r] = b; h[b]++; }
            });
            bstart.assign(nbk + 1, 0);
            {
                uint64_t acc = 0;
                for (size_t b = 0; b < nbk; b++) {
                    bstart[b] = acc;
                    for (size_t t = 0; t < T; t++) { uint64_t x = hoff[t * nbk + b]; hoff[t * nbk + b] = acc; acc += x; }
                }
                bstart[nbk] = acc;
            }
            pfor(T, [&](size_t t, int) {
                uint64_t lo = N * t / T, hi = N * (t + 1) / T;
                vector<uint64_t> cur(hoff.begin() + t * nbk, hoff.begin() + (t + 1) * nbk);
                for (uint64_t r = lo; r < hi; r++) { uint64_t p = cur[bid[r]]++; arr[p] = KI2{keyof(r), p}; }
            });
            lpermb.alloc(N * 4);
            uint32_t* lperm = lpermb.as<uint32_t>();
            pfor(nbk, [&](size_t b, int) {
                sort(arr + bstart[b], arr + bstart[b + 1],
                     [](const KI2& x, const KI2& y) { return x.k < y.k || (x.k == y.k && x.p < y.p); });
                for (uint64_t j = bstart[b]; j < bstart[b + 1]; j++) lperm[j] = (uint32_t)arr[j].p;
            });
            apply = [&, bid, lperm](Buf& src, size_t esz) {
                if (!scratch.p) scratch.alloc(N * 8);
                Buf& tmp = scratch;
                Buf dst(N * esz);
                auto run = [&](auto* s, auto* m, auto* d) {
                    pfor(T, [&](size_t t, int) {  // phase 1: stable scatter into buckets
                        uint64_t lo = N * t / T, hi = N * (t + 1) / T;
                        vector<uint64_t> cur(hoff.begin() + t * nbk, hoff.begin() + (t + 1) * nbk);
                        for (uint64_t r = lo; r < hi; r++) m[cur[bid[r]]++] = s[r];
                    });
                    pfor(nbk, [&](size_t b, int) {  // phase 2: permutation within each bucket
                        for (uint64_t j = bstart[b]; j < bstart[b + 1]; j++) d[j] = m[lperm[j]];
                    });
                };
                switch (esz) {
                    case 1: run(src.as<uint8_t>(), tmp.as<uint8_t>(), dst.as<uint8_t>()); break;
                    case 2: run(src.as<uint16_t>(), tmp.as<uint16_t>(), dst.as<uint16_t>()); break;
                    case 4: run(src.as<uint32_t>(), tmp.as<uint32_t>(), dst.as<uint32_t>()); break;
                    default: run(src.as<uint64_t>(), tmp.as<uint64_t>(), dst.as<uint64_t>()); break;
                }
                src = std::move(dst);
            };
        } else {
            // generic fallback (composite key would exceed 64 bits): comparison sort + random gather
            permb.alloc(N * 4);
            uint32_t* perm = permb.as<uint32_t>();
            for (uint64_t i = 0; i < N; i++) perm[i] = (uint32_t)i;
            sort(perm, perm + N, [&](uint32_t a, uint32_t b) { return less_rows(a, b); });
            apply = [&, perm](Buf& src, size_t esz) {
                Buf dst(N * esz);
                pfor((N + BLOCK - 1) / BLOCK, [&](size_t g, int) {
                    uint64_t lo = g * BLOCK, hi = min(N, lo + BLOCK);
                    auto run = [&](auto* s, auto* d) { for (uint64_t j = lo; j < hi; j++) d[j] = s[perm[j]]; };
                    switch (esz) {
                        case 1: run(src.as<uint8_t>(), dst.as<uint8_t>()); break;
                        case 2: run(src.as<uint16_t>(), dst.as<uint16_t>()); break;
                        case 4: run(src.as<uint32_t>(), dst.as<uint32_t>()); break;
                        default: run(src.as<uint64_t>(), dst.as<uint64_t>()); break;
                    }
                });
                src = std::move(dst);
            };
        }
        tlog("sorted");
        bool any_exc = false;
        for (auto& w : cw) any_exc |= !w.exc.empty();
        if (any_exc) {  // map input rows of non-canonical spellings to final rows
            Buf ids(N * 4);
            uint32_t* id = ids.as<uint32_t>();
            pfor((N + BLOCK - 1) / BLOCK, [&](size_t g, int) {
                for (uint64_t j = g * BLOCK, hi = min(N, j + BLOCK); j < hi; j++) id[j] = (uint32_t)j;
            });
            apply(ids, 4);  // ids[final row] = input row
            Buf invb(N * 4);
            uint32_t* inv = invb.as<uint32_t>();
            id = ids.as<uint32_t>();
            pfor((N + BLOCK - 1) / BLOCK, [&](size_t g, int) {
                for (uint64_t j = g * BLOCK, hi = min(N, j + BLOCK); j < hi; j++) inv[id[j]] = (uint32_t)j;
            });
            for (auto& w : cw) {
                for (auto& e : w.exc) e.row = inv[e.row];
                sort(w.exc.begin(), w.exc.end(), [](const Exc& a, const Exc& b) { return a.row < b.row; });
            }
        }
        // move every column into key order; key columns are rebuilt from the sorted composite keys
        for (int c = 0; c < nc; c++) {
            ColWork& w = cw[c];
            K k = w.def->kind;
            int kj = -1;
            for (size_t j = 0; j < sk.size(); j++) if (sk[j] == c) kj = (int)j;
            if (composite && kj >= 0) {  // stored value = (key bits + mn) - fbase, straight from the sorted keys
                const KI2* arr = arrb.as<KI2>();
                const int sh = kshift[kj];
                const uint64_t mask = kbits[kj] >= 64 ? ~0ull : ((1ull << kbits[kj]) - 1);
                const uint64_t off = (uint64_t)w.mn - (uint64_t)w.fbase;
                w.enc.alloc(N * w.width);
                w.num.release();
                pfor((N + BLOCK - 1) / BLOCK, [&](size_t g, int) {
                    auto run = [&](auto* o) {
                        using OT = std::remove_pointer_t<decltype(o)>;
                        for (uint64_t j = g * BLOCK, hi = min(N, j + BLOCK); j < hi; j++) o[j] = (OT)(((arr[j].k >> sh) & mask) + off);
                    };
                    switch (w.width) {
                        case 1: run(w.enc.as<uint8_t>()); break;
                        case 2: run(w.enc.as<uint16_t>()); break;
                        case 4: run(w.enc.as<uint32_t>()); break;
                        default: run(w.enc.as<uint64_t>()); break;
                    }
                });
                continue;
            }
            if (kj >= 0) { apply(w.num, (size_t)w.def->tw); continue; }  // fallback path: narrowed below
            if (k == KS && !w.is_dict) apply(w.ref, 8);
            else apply(w.enc, (size_t)w.width);
        }
        tlog("gathered");
    }
    for (int c = 0; c < nc; c++)  // key columns still wide (input was in order, or fallback sort path)
        if (cw[c].num.p && !cw[c].enc.p) narrow(cw[c]);

    // ---- encode & write ----
    string tdir = store_dir + "/" + td.name;
    if (mkdir(tdir.c_str(), 0755) != 0) die("mkdir " + tdir);
    const uint64_t nblocks = (N + BLOCK - 1) / BLOCK;
    string sk_names;
    for (size_t j = 0; j < sk.size(); j++) sk_names += (j ? "," : "") + string(td.cols[sk[j]].name);
    char line[1024];
    snprintf(line, sizeof line, "table name=%s rows=%llu block_rows=%llu nblocks=%llu sort_key=%s ncols=%d input_in_key_order=%d\n",
             td.name, (unsigned long long)N, (unsigned long long)BLOCK, (unsigned long long)nblocks, sk_names.c_str(), nc,
             (int)in_order);
    meta_out += line;

    for (int c = 0; c < nc; c++) {
        ColWork& w = cw[c];
        const ColDef& d = *w.def;
        string pre = tdir + "/" + d.name;
        if (d.kind == KI || d.kind == KD || d.kind == KT) {
            // one pass over the stored (narrow) values: zone maps, sortedness, distinct values
            const int64_t mn = w.mn, mx = w.mx, fb = w.fbase;
            const uint64_t range = (uint64_t)mx - (uint64_t)mn;
            const uint64_t dshift = (uint64_t)mn - (uint64_t)fb;  // bitmap index = stored - dshift
            const bool do_ndv = range < (1ull << 26);
            vector<atomic<uint64_t>> bm(do_ndv ? (range >> 6) + 1 : 0);
            for (auto& x : bm) x.store(0, memory_order_relaxed);
            vector<int64_t> zm(2 * nblocks);
            vector<uint8_t> bsorted(nblocks), bstrict(nblocks);
            pfor(nblocks, [&](size_t b, int) {
                uint64_t lo = b * BLOCK, hi = min(N, lo + BLOCK);
                auto run = [&](auto* v) {
                    using VT = std::remove_const_t<std::remove_pointer_t<decltype(v)>>;
                    VT zmn = v[lo], zmx = v[lo];
                    bool so = true, stc = true;
                    for (uint64_t r = lo + 1; r < hi; r++) {
                        VT x = v[r], y = v[r - 1];
                        zmn = min(zmn, x); zmx = max(zmx, x);
                        so &= (y <= x); stc &= (y < x);
                    }
                    if (hi < N) { VT x = v[hi], y = v[hi - 1]; so &= (y <= x); stc &= (y < x); }
                    zm[2 * b] = fb + (int64_t)zmn; zm[2 * b + 1] = fb + (int64_t)zmx; bsorted[b] = so; bstrict[b] = stc;
                    if (do_ndv) {
                        uint64_t prev = ~0ull;
                        for (uint64_t r = lo; r < hi; r++) {
                            uint64_t x = (uint64_t)v[r] - dshift;
                            if (x == prev) continue;
                            prev = x;
                            uint64_t bit = 1ull << (x & 63);
                            atomic<uint64_t>& wd = bm[x >> 6];
                            if (!(wd.load(memory_order_relaxed) & bit)) wd.fetch_or(bit, memory_order_relaxed);
                        }
                    }
                };
                switch (w.width) {
                    case 1: run(w.enc.as<const uint8_t>()); break;
                    case 2: run(w.enc.as<const uint16_t>()); break;
                    case 4: run(w.enc.as<const uint32_t>()); break;
                    default: run(w.enc.as<const uint64_t>()); break;
                }
            });
            bool sorted = true, strict = true;
            for (size_t b = 0; b < nblocks; b++) { sorted &= (bool)bsorted[b]; strict &= (bool)bstrict[b]; }
            const bool seq = N > 0 && strict && range == N - 1;
            int64_t ndv = -1;
            if (do_ndv) { ndv = 0; for (auto& x : bm) ndv += __builtin_popcountll(x.load(memory_order_relaxed)); }
            if (seq) ndv = (int64_t)N;
            int width = seq ? 0 : w.width;
            int64_t fbase = seq ? mn : fb;
            if (seq) w.enc.release();
            else output_buf(pre + ".data", std::move(w.enc), N * w.width);
            write_file(pre + ".zmap", zm.data(), zm.size() * 8);
            if (!w.exc.empty()) {  // "<final row> <raw spelling>\n" per non-canonical value, ascending rows
                string t;
                for (auto& e : w.exc) { t += to_string(e.row); t += ' '; t.append(base + e.off, e.len); t += '\n'; }
                write_file(pre + ".exc", t.data(), t.size());
            }
            bool unique = strict || (ndv >= 0 && (uint64_t)ndv == N);
            const char* kn = d.kind == KI ? "int" : d.kind == KD ? "decimal" : "date";
            snprintf(line, sizeof line,
                     "col name=%s type=%s kind=%s enc=%s width=%d base=%lld min=%lld max=%lld ndv=%lld sorted=%d strict=%d unique=%d dense=%d exc=%zu\n",
                     d.name, d.type, kn, seq ? "seq" : "for", width, (long long)fbase, (long long)mn,
                     (long long)mx, (long long)ndv, (int)sorted, (int)strict, (int)unique, (int)seq, w.exc.size());
            meta_out += line;
        } else if (d.kind == KC) {
            const uint8_t* v = w.enc.as<uint8_t>();
            vector<array<uint64_t, 256>> cnt(g_T);
            for (auto& a : cnt) a.fill(0);
            pfor(nblocks, [&](size_t b, int tid) {
                uint64_t lo = b * BLOCK, hi = min(N, lo + BLOCK);
                auto& h = cnt[tid];
                for (uint64_t r = lo; r < hi; r++) h[v[r]]++;
            });
            output_buf(pre + ".data", std::move(w.enc), N);
            array<uint64_t, 256> tot{};
            for (auto& a : cnt) for (int i = 0; i < 256; i++) tot[i] += a[i];
            write_file(pre + ".cnt", tot.data(), 256 * 8);
            int ndv = 0, mnb = 256, mxb = -1;
            for (int i = 0; i < 256; i++) if (tot[i]) { ndv++; mnb = min(mnb, i); mxb = max(mxb, i); }
            if (!ndv) mnb = mxb = 0;
            snprintf(line, sizeof line,
                     "col name=%s type=%s kind=char1 enc=char1 width=1 min=%d max=%d ndv=%d min_len=%d max_len=%d ascii=%d unique=%d\n",
                     d.name, d.type, mnb, mxb, ndv, N ? 1 : 0, N ? 1 : 0, (int)(mxb < 128), (int)((uint64_t)ndv == N));
            meta_out += line;
        } else if (w.is_dict) {
            const uint32_t K = (uint32_t)w.dict.size();
            const int width = w.width;
            vector<vector<uint64_t>> cnt(g_T, vector<uint64_t>(K, 0));
            pfor(nblocks, [&](size_t b, int tid) {
                uint64_t lo = b * BLOCK, hi = min(N, lo + BLOCK);
                uint64_t* h = cnt[tid].data();
                if (width == 1) { const uint8_t* o = w.enc.as<uint8_t>(); for (uint64_t r = lo; r < hi; r++) h[o[r]]++; }
                else { const uint16_t* o = w.enc.as<uint16_t>(); for (uint64_t r = lo; r < hi; r++) h[o[r]]++; }
            });
            output_buf(pre + ".data", std::move(w.enc), N * width);
            vector<uint64_t> tot(K, 0);
            for (auto& a : cnt) for (uint32_t i = 0; i < K; i++) tot[i] += a[i];
            vector<uint32_t> doff(K + 1, 0);
            string dbytes;
            for (uint32_t i = 0; i < K; i++) { dbytes += w.dict[i]; doff[i + 1] = (uint32_t)dbytes.size(); }
            write_file(pre + ".dictoff", doff.data(), doff.size() * 4);
            write_file(pre + ".dictstr", dbytes.data(), dbytes.size());
            write_file(pre + ".cnt", tot.data(), tot.size() * 8);
            snprintf(line, sizeof line,
                     "col name=%s type=%s kind=string enc=dict width=%d dict_size=%u ndv=%u min_len=%u max_len=%u ascii=%d unique=%d\n",
                     d.name, d.type, width, K, K, w.minlen, w.maxlen, (int)w.ascii, (int)((uint64_t)K == N));
            meta_out += line;
        } else {
            // plain strings: offsets + bytes
            const uint64_t* refs = w.ref.as<uint64_t>();
            vector<uint64_t> bsum(nblocks + 1, 0);
            pfor(nblocks, [&](size_t b, int) {
                uint64_t lo = b * BLOCK, hi = min(N, lo + BLOCK), s = 0;
                for (uint64_t r = lo; r < hi; r++) s += refs[r] & 0xFFFF;
                bsum[b + 1] = s;
            });
            for (size_t b = 0; b < nblocks; b++) bsum[b + 1] += bsum[b];
            const uint64_t total = bsum[nblocks];
            const int ow = total <= 0xFFFFFFFFull ? 4 : 8;
            OutMap offo(pre + ".off", (N + 1) * ow);
            OutMap byo(pre + ".str", total);
            pfor(nblocks, [&](size_t b, int) {
                uint64_t lo = b * BLOCK, hi = min(N, lo + BLOCK), o = bsum[b];
                char* dst = byo.as<char>();
                for (uint64_t r = lo; r < hi; r++) {
                    if (ow == 4) offo.as<uint32_t>()[r] = (uint32_t)o; else offo.as<uint64_t>()[r] = o;
                    uint32_t len = (uint32_t)(refs[r] & 0xFFFF);
                    memcpy(dst + o, base + (refs[r] >> 16), len);
                    o += len;
                }
            });
            if (ow == 4) offo.as<uint32_t>()[N] = (uint32_t)total; else offo.as<uint64_t>()[N] = total;
            int64_t ndv = -1;
            if (N <= (1ull << 22)) {
                SDict s;
                s.init(1024);
                for (uint64_t r = 0; r < N; r++) {
                    const char* p = base + (refs[r] >> 16);
                    uint32_t len = (uint32_t)(refs[r] & 0xFFFF);
                    s.insert(p, len, hash_bytes(p, len));
                }
                ndv = (int64_t)s.size();
            }
            snprintf(line, sizeof line,
                     "col name=%s type=%s kind=string enc=plain off_width=%d ndv=%lld min_len=%u max_len=%u ascii=%d unique=%d\n",
                     d.name, d.type, ow, (long long)ndv, w.minlen, w.maxlen, (int)w.ascii, (int)(ndv >= 0 && (uint64_t)ndv == N));
            meta_out += line;
        }
        if (g_verbose) { string m = string("  enc ") + d.name; tlog(m.c_str()); }
        // release temp memory early
        w.num.release(); w.code.release(); w.ch.release(); w.ref.release();
    }
    flush_outputs();
    if (fsz) munmap((void*)base, fsz);
    tlog(td.name);
}

int main(int argc, char** argv) {
    if (argc != 4) { fprintf(stderr, "usage: %s <csv_dir> <store_dir> <num_threads>\n", argv[0]); return 2; }
    g_t0 = now();
    string csv = argv[1], store = argv[2];
    g_T = max(1, atoi(argv[3]));
    if (mkdir(store.c_str(), 0755) != 0) die("cannot create store dir " + store);
    Pool pool(g_T);
    g_pool = &pool;
    meta_out = "# AgentDB pump store, format 1. See CATALOG.md. One 'table' line followed by its 'col' lines.\nformat agentdb-pumps 1\n";
    for (const TabDef& td : SCHEMA) load_table(td, csv, store);
    write_file(store + "/meta.txt", meta_out.data(), meta_out.size());
    tlog("done");
    return 0;
}
