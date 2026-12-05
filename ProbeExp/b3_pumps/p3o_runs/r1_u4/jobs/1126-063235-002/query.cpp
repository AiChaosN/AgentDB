// U4: per pump/day dashboard of one site. See REPORT.md.
#include "/path/to/AgentDB/ProbeExp/b3_pumps/published/store.h"
#include <charconv>
#include <chrono>
#include <immintrin.h>
#include <functional>
#include <array>
#include <pthread.h>
#include <sys/resource.h>
using namespace agentdb;

static bool TIMING = getenv("U4_TIMING") != nullptr;
static double now_us() { return std::chrono::duration<double, std::micro>(std::chrono::steady_clock::now().time_since_epoch()).count(); }

[[noreturn]] static void die(const char* msg) { fprintf(stderr, "%s\n", msg); fflush(stderr); _exit(1); }

// ---------------- lean store loader: only the columns this query needs ----------------
struct Need { const char* table; const char* col; Column* out; };

static const void* map_file(const std::string& path, size_t& n) {
    int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) die(("cannot open " + path).c_str());
    struct stat st; fstat(fd, &st); n = (size_t)st.st_size;
    if (n == 0) { ::close(fd); return nullptr; }
    void* p = mmap(nullptr, n, PROT_READ, MAP_SHARED, fd, 0);
    ::close(fd);
    if (p == MAP_FAILED) die(("mmap failed: " + path).c_str());
    return p;
}

static bool kv_get(std::string_view line, std::string_view key, std::string_view& val) {
    size_t pos = 0;
    while (pos < line.size()) {
        while (pos < line.size() && (line[pos] == ' ' || line[pos] == '\t')) pos++;
        size_t e = pos; while (e < line.size() && line[e] != ' ' && line[e] != '\t') e++;
        std::string_view tok = line.substr(pos, e - pos);
        if (tok.size() > key.size() && tok.substr(0, key.size()) == key && tok[key.size()] == '=') { val = tok.substr(key.size() + 1); return true; }
        pos = e;
    }
    return false;
}
static int64_t kv_int(std::string_view line, std::string_view key, int64_t def = 0) {
    std::string_view v; if (!kv_get(line, key, v)) return def;
    int64_t x = 0; auto r = std::from_chars(v.data(), v.data() + v.size(), x);
    if (r.ec != std::errc()) die("bad meta.txt value");
    return x;
}

struct TableInfo { uint64_t rows = 0; std::string sort_key0; };

static void load(const std::string& dir, Need* needs, int nneed, TableInfo& tpump, TableInfo& tread) {
    size_t n; const char* m = (const char*)map_file(dir + "/meta.txt", n);
    if (!m) die("empty meta.txt");
    std::string_view all(m, n), curt; uint64_t currows = 0;
    int found = 0;
    size_t pos = 0;
    while (pos < all.size()) {
        size_t e = all.find('\n', pos); if (e == std::string_view::npos) e = all.size();
        std::string_view line = all.substr(pos, e - pos); pos = e + 1;
        if (line.empty() || line[0] == '#') continue;
        std::string_view v;
        if (line.substr(0, 6) == "table ") {
            kv_get(line, "name", curt); currows = (uint64_t)kv_int(line, "rows");
            TableInfo* ti = curt == "pump" ? &tpump : curt == "reading" ? &tread : nullptr;
            if (ti) { ti->rows = currows; std::string_view sk; if (kv_get(line, "sort_key", sk)) ti->sort_key0 = std::string(sk.substr(0, sk.find(','))); }
        } else if (line.substr(0, 4) == "col ") {
            std::string_view name; kv_get(line, "name", name);
            for (int i = 0; i < nneed; i++) {
                if (curt != needs[i].table || name != needs[i].col) continue;
                Column& c = *needs[i].out;
                c.table = std::string(curt); c.name = std::string(name); c.rows = currows;
                std::string_view k, en; kv_get(line, "kind", k); kv_get(line, "enc", en);
                c.kind = k == "int" ? Kind::Int : k == "decimal" ? Kind::Decimal : k == "date" ? Kind::Date : k == "string" ? Kind::String : Kind::Char1;
                c.enc = en == "seq" ? Enc::Seq : en == "for" ? Enc::For : en == "dict" ? Enc::Dict : en == "plain" ? Enc::Plain : Enc::Char1;
                if (!c.is_numeric() || (c.enc != Enc::Seq && c.enc != Enc::For)) die("unexpected encoding of a numeric column");
                c.width = (int)kv_int(line, "width"); c.base = kv_int(line, "base");
                c.min = kv_int(line, "min"); c.max = kv_int(line, "max"); c.ndv = kv_int(line, "ndv", -1);
                c.sorted = kv_int(line, "sorted"); c.strict = kv_int(line, "strict"); c.unique = kv_int(line, "unique"); c.dense = kv_int(line, "dense");
                if (c.enc == Enc::For) {
                    if (c.width != 1 && c.width != 2 && c.width != 4 && c.width != 8) die("bad width");
                    size_t sz; c.data = map_file(dir + "/" + c.table + "/" + c.name + ".data", sz);
                    if (sz < currows * (uint64_t)c.width) die("short data file");
                }
                found++;
            }
        }
    }
    if (found != nneed) die("missing column in meta.txt");
}

// ---------------- parameters ----------------
static bool parse_date(const char* s, int64_t& out) {
    int64_t y = 0, m = 0, d = 0; int ny = 0, nm = 0, nd = 0; const char* p = s;
    while (*p == ' ') p++;
    while (*p >= '0' && *p <= '9') { y = y * 10 + (*p - '0'); p++; ny++; if (ny > 6) return false; }
    if (*p++ != '-' || !ny) return false;
    while (*p >= '0' && *p <= '9') { m = m * 10 + (*p - '0'); p++; nm++; if (nm > 2) return false; }
    if (*p++ != '-' || !nm) return false;
    while (*p >= '0' && *p <= '9') { d = d * 10 + (*p - '0'); p++; nd++; if (nd > 2) return false; }
    while (*p == ' ') p++;
    if (*p || !nd || m < 1 || m > 12 || d < 1) return false;
    static const int md[] = {31,28,31,30,31,30,31,31,30,31,30,31};
    bool leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    if (d > md[m - 1] + (m == 2 && leap)) return false;
    out = days_from_civil(y, (unsigned)m, (unsigned)d);
    return true;
}

struct Ent { uint32_t k; int32_t pad; int64_t day; uint64_t n; int64_t flow; int64_t pmax; int64_t power; };

// small open-addressing hash: stored r_pump value -> local pump index
struct PHash {
    std::vector<uint64_t> keys; std::vector<int32_t> vals; uint64_t mask = 0;
    void init(size_t K) { size_t c = 16; while (c < 2 * K + 2) c <<= 1; keys.assign(c, ~0ull); vals.assign(c, -1); mask = c - 1; }
    static uint64_t h(uint64_t x) { return (x * 0x9E3779B97F4A7C15ull) >> 20; }
    void put(uint64_t key, int32_t v) { uint64_t i = h(key) & mask; while (keys[i] != ~0ull && keys[i] != key) i = (i + 1) & mask; keys[i] = key; vals[i] = v; }
    int32_t get(uint64_t key) const { uint64_t i = h(key) & mask; while (true) { if (keys[i] == key) return vals[i]; if (keys[i] == ~0ull) return -1; i = (i + 1) & mask; } }
};

// spin pool: workers are started once and run successive jobs (avoids repeated thread creation)
struct Pool {
    // one Job per run(); jobs are never freed (only a few per process), so a late worker that still holds an
    // old job pointer only finds its item counter exhausted.
    struct Job { const std::function<void(size_t, int)>* fn; size_t n; std::atomic<size_t> next{0}; std::atomic<size_t> done{0}; };
    int nt = 1;
    std::atomic<Job*> cur{nullptr};
    struct Arg { Pool* p; int tid; };
    std::vector<Arg> args;
    // tree spawn: thread t starts threads 2t+1 and 2t+2, so the start-up latency is O(log nt)
    void spawn_children(int t) {
        for (int c = 2 * t + 1; c <= 2 * t + 2 && c < nt; c++) {
            pthread_attr_t at; pthread_attr_init(&at); pthread_attr_setstacksize(&at, 1 << 20);
            pthread_attr_setdetachstate(&at, PTHREAD_CREATE_DETACHED);
            pthread_t id;
            if (pthread_create(&id, &at, &Pool::entry, &args[c]) != 0) die("pthread_create failed");
            pthread_attr_destroy(&at);
        }
    }
    static void* entry(void* a) { Arg* x = (Arg*)a; x->p->spawn_children(x->tid); x->p->worker(x->tid); return nullptr; }
    void start(int k) {
        nt = std::max(1, k);
        args.resize(nt);
        for (int t = 0; t < nt; t++) args[t] = Arg{this, t};
        spawn_children(0);
    }
    static void items(Job* j, int tid) {
        size_t i, c = 0;
        while ((i = j->next.fetch_add(1, std::memory_order_relaxed)) < j->n) { (*j->fn)(i, tid); c++; }
        if (c) j->done.fetch_add(c, std::memory_order_acq_rel);
    }
    void worker(int tid) {
        Job* seen = nullptr; unsigned spins = 0;
        for (;;) {
            Job* j = cur.load(std::memory_order_acquire);
            if (j == seen) { if (++spins < 4000) _mm_pause(); else { spins = 3000; std::this_thread::yield(); } continue; }
            spins = 0; seen = j;
            items(j, tid);
        }
    }
    void run(size_t n_, const std::function<void(size_t, int)>& f) {
        if (n_ == 0) return;
        if (nt == 1) { for (size_t i = 0; i < n_; i++) f(i, 0); return; }
        Job* j = new Job; j->fn = &f; j->n = n_;
        cur.store(j, std::memory_order_release);
        items(j, 0);
        while (j->done.load(std::memory_order_acquire) != n_) _mm_pause();
    }
};

int main(int argc, char** argv) {
    if (argc < 6) die("usage: query <store> <threads> <site> <d1> <d2>");
    double t0 = now_us();
    int T = std::max(1, atoi(argv[2]));
    errno = 0; char* endp;
    long long site = strtoll(argv[3], &endp, 10);
    if (argv[3][0] == 0 || *endp || errno) die("invalid BIGINT");
    int64_t d1, d2;
    if (!parse_date(argv[4], d1)) die("invalid date");
    if (!parse_date(argv[5], d2)) die("invalid date");

    Column p_id, p_site, r_pump, r_day, r_flow, r_pres, r_power;
    Need needs[] = {{"pump", "p_id", &p_id}, {"pump", "p_site", &p_site}, {"reading", "r_pump", &r_pump}, {"reading", "r_day", &r_day},
                    {"reading", "r_flow", &r_flow}, {"reading", "r_pressure", &r_pres}, {"reading", "r_power", &r_power}};
    TableInfo TP, TR;
    load(argv[1], needs, 7, TP, TR);
    const uint64_t PR = TP.rows, RR = TR.rows;
    double t1 = now_us();

#ifdef FORCE_GENERAL
    bool sorted = false;
#else
    bool sorted = r_day.sorted;
#endif  // fact recorded by the loader (also implied by sort_key r_day,...)
    fprintf(stderr, "PATH r_day_sorted=%s\n", sorted ? "fast" : "general");

    // ---- row range ----
    if (d1 >= d2 || RR == 0) { fflush(stdout); fflush(stderr); _exit(0); }
    uint64_t lo = 0, hi = RR;
    if (sorted) { lo = r_day.lower_bound_row(d1); hi = r_day.lower_bound_row(d2); }
    if (lo >= hi) { fflush(stdout); fflush(stderr); _exit(0); }
    const uint64_t nrows = hi - lo;
    uint64_t CH = nrows / ((uint64_t)T * 4);
    CH = std::max<uint64_t>(16384, std::min<uint64_t>(CH, 1 << 18));
    CH = (CH + 4095) & ~4095ull;
    const uint64_t nch = (nrows + CH - 1) / CH;
    static const uint64_t RPT = 98304;  // rows per thread (tuned: page-fault contention makes >16 threads slower)
    const int TT = (int)std::min<uint64_t>({(uint64_t)T, nch, (nrows + RPT - 1) / RPT, (uint64_t)16});
    Pool pool; pool.start(TT);   // workers spin while the main thread selects the pumps
    std::vector<std::vector<Ent>> res(nch);

    // ---- pumps of the site, sorted by p_id ----
    std::vector<int64_t> pidv;
    if (PR && site >= p_site.min && site <= p_site.max) {
        uint64_t target = (uint64_t)(site - p_site.base);
        std::vector<uint64_t> prow;
        p_site.visit([&](auto p) {
            uint64_t i = 0;
#ifdef __AVX512F__
            using ET = std::remove_cv_t<std::remove_reference_t<decltype(p[0])>>;
            if constexpr (std::is_same_v<ET, uint16_t>) {
                const __m512i t = _mm512_set1_epi16((short)(uint16_t)target);
                for (; i + 32 <= PR; i += 32) {
                    __mmask32 m = _mm512_cmpeq_epi16_mask(_mm512_loadu_si512((const void*)(p + i)), t);
                    while (m) { prow.push_back(i + __builtin_ctz(m)); m &= m - 1; }
                }
            } else if constexpr (std::is_same_v<ET, uint32_t>) {
                const __m512i t = _mm512_set1_epi32((int)(uint32_t)target);
                for (; i + 16 <= PR; i += 16) {
                    __mmask16 m = _mm512_cmpeq_epi32_mask(_mm512_loadu_si512((const void*)(p + i)), t);
                    while (m) { prow.push_back(i + __builtin_ctz(m)); m &= m - 1; }
                }
            }
#endif
            for (; i < PR; i++) if ((uint64_t)p[i] == target) prow.push_back(i);
        });
        pidv.reserve(prow.size());
        for (uint64_t r : prow) pidv.push_back(p_id.get(r));
        if (!std::is_sorted(pidv.begin(), pidv.end())) std::sort(pidv.begin(), pidv.end());
    }
    // keep only pumps whose key can occur in r_pump
    {
        std::vector<int64_t> keep;
        for (int64_t v : pidv) if (v >= r_pump.min && v <= r_pump.max) keep.push_back(v);
        pidv.swap(keep);
    }
    const uint32_t K = (uint32_t)pidv.size();
    if (K == 0) { fflush(stdout); fflush(stderr); _exit(0); }

    // ---- filter structures over the stored r_pump domain ----
    const uint64_t smin = (uint64_t)(r_pump.min - r_pump.base), srange = (uint64_t)(r_pump.max - r_pump.min);
    PHash ph; ph.init(K);
    for (uint32_t k = 0; k < K; k++) ph.put((uint64_t)(pidv[k] - r_pump.base), (int32_t)k);
    const bool use_bm = srange < (1ull << 31);
    uint64_t* bm = nullptr;
    if (use_bm) {
        bm = (uint64_t*)calloc(srange / 64 + 2, 8);
        for (uint32_t k = 0; k < K; k++) { uint64_t s = (uint64_t)(pidv[k] - r_pump.base) - smin; bm[s >> 6] |= 1ull << (s & 63); }
    }

    // two-hash Bloom pre-filter (1024 bits each) over stored r_pump values; exact check follows via bm
    alignas(64) uint16_t bl16[2][64] = {}; alignas(64) uint32_t bl32[2][32] = {};
    bool use_bloom = false;
    if (use_bm && (r_pump.width == 2 || r_pump.width == 4) && r_pump.enc == Enc::For) {
        for (uint32_t k = 0; k < K; k++) {
            uint64_t sv = (uint64_t)(pidv[k] - r_pump.base);
            if (r_pump.width == 2) {
                uint16_t v = (uint16_t)sv, h1 = v & 1023, h2 = (uint16_t)(v * 0x9E37u) >> 6;
                bl16[0][h1 >> 4] |= (uint16_t)(1u << (h1 & 15)); bl16[1][h2 >> 4] |= (uint16_t)(1u << (h2 & 15));
            } else {
                uint32_t v = (uint32_t)sv, h1 = v & 1023, h2 = (v * 0x9E3779B1u) >> 22;
                bl32[0][h1 >> 5] |= 1u << (h1 & 31); bl32[1][h2 >> 5] |= 1u << (h2 & 31);
            }
        }
        int f1 = 0, f2 = 0;
        if (r_pump.width == 2) for (int w = 0; w < 64; w++) { f1 += __builtin_popcount(bl16[0][w]); f2 += __builtin_popcount(bl16[1][w]); }
        else for (int w = 0; w < 32; w++) { f1 += __builtin_popcount(bl32[0][w]); f2 += __builtin_popcount(bl32[1][w]); }
#ifdef NO_BLOOM
        f1 = 1024; f2 = 1024;
#endif
        use_bloom = (double)f1 * f2 / (1024.0 * 1024.0) < 0.08;  // expected pass rate on uniform keys
    }

    double t2 = now_us();

    struct TState { uint32_t* pos = nullptr; std::vector<uint32_t> touched; std::unordered_map<uint64_t, uint32_t> hm; };
    std::vector<TState> ts(TT);

    std::function<void(size_t, int)> scanf_ = [&](size_t c, int tid) {
        TState& S = ts[tid];
        uint64_t b = lo + c * CH, e = std::min(hi, b + CH);
        std::vector<Ent>& o = res[c];
        r_pump.visit([&](auto pp) {
            using ET = std::remove_cv_t<std::remove_reference_t<decltype(pp[0])>>;
            int64_t curday = INT64_MIN;
            uint32_t* pos = nullptr;
            if (sorted) { if (!S.pos) S.pos = (uint32_t*)calloc(K, 4); pos = S.pos; }
            auto& m = S.hm; if (!sorted) m.clear();
            auto proc = [&](uint64_t i, uint64_t s) __attribute__((always_inline)) {
                int32_t k = ph.get(s);
                int64_t day = r_day.get(i);
                if (sorted) {
                    if (day != curday) { for (uint32_t t : S.touched) pos[t] = 0; S.touched.clear(); curday = day; }
                    int64_t f = r_flow.get(i), pr = r_pres.get(i), pw = r_power.get(i);
                    uint32_t ps = pos[k];
                    if (ps == 0) { o.push_back(Ent{(uint32_t)k, 0, day, 1, f, pr, pw}); pos[k] = (uint32_t)o.size(); S.touched.push_back(k); }
                    else { Ent& a = o[ps - 1]; a.n++; a.flow += f; if (pr > a.pmax) a.pmax = pr; a.power += pw; }
                } else {
                    if (day < d1 || day >= d2) return;
                    int64_t f = r_flow.get(i), pr = r_pres.get(i), pw = r_power.get(i);
                    uint64_t key = ((uint64_t)k << 32) ^ (uint64_t)(uint32_t)(day - d1);
                    auto it = m.find(key);
                    if (it == m.end()) { m.emplace(key, (uint32_t)o.size()); o.push_back(Ent{(uint32_t)k, 0, day, 1, f, pr, pw}); }
                    else { Ent& a = o[it->second]; a.n++; a.flow += f; if (pr > a.pmax) a.pmax = pr; a.power += pw; }
                }
            };
            uint64_t i = b;
#if defined(__AVX512F__) && !defined(NO_SIMD)
            if constexpr (std::is_same_v<ET, uint16_t> || std::is_same_v<ET, uint32_t>) {
                if (use_bloom) {
                    if constexpr (std::is_same_v<ET, uint16_t>) {
                        const __m512i A0 = _mm512_load_si512(bl16[0]), A1 = _mm512_load_si512(bl16[0] + 32),
                                      B0 = _mm512_load_si512(bl16[1]), B1 = _mm512_load_si512(bl16[1] + 32);
                        const __m512i c15 = _mm512_set1_epi16(15), one = _mm512_set1_epi16(1), mul = _mm512_set1_epi16((short)0x9E37);
                        for (; i + 32 <= e; i += 32) {
                            __m512i v = _mm512_loadu_si512((const void*)(pp + i));
                            __m512i w1 = _mm512_permutex2var_epi16(A0, _mm512_srli_epi16(v, 4), A1);
                            __m512i b1 = _mm512_srlv_epi16(w1, _mm512_and_si512(v, c15));
                            __m512i h2 = _mm512_srli_epi16(_mm512_mullo_epi16(v, mul), 6);
                            __m512i w2 = _mm512_permutex2var_epi16(B0, _mm512_srli_epi16(h2, 4), B1);
                            __m512i b2 = _mm512_srlv_epi16(w2, _mm512_and_si512(h2, c15));
                            __mmask32 mk = _mm512_test_epi16_mask(_mm512_and_si512(b1, b2), one);
                            while (mk) {
                                unsigned j = __builtin_ctz(mk); mk &= mk - 1;
                                uint64_t sv = (uint64_t)pp[i + j], x = sv - smin;
                                if ((bm[x >> 6] >> (x & 63)) & 1) proc(i + j, sv);
                            }
                        }
                    } else {
                        const __m512i A0 = _mm512_load_si512(bl32[0]), A1 = _mm512_load_si512(bl32[0] + 16),
                                      B0 = _mm512_load_si512(bl32[1]), B1 = _mm512_load_si512(bl32[1] + 16);
                        const __m512i c31 = _mm512_set1_epi32(31), one = _mm512_set1_epi32(1), mul = _mm512_set1_epi32((int)0x9E3779B1u);
                        for (; i + 16 <= e; i += 16) {
                            __m512i v = _mm512_loadu_si512((const void*)(pp + i));
                            __m512i w1 = _mm512_permutex2var_epi32(A0, _mm512_srli_epi32(v, 5), A1);
                            __m512i b1 = _mm512_srlv_epi32(w1, _mm512_and_si512(v, c31));
                            __m512i h2 = _mm512_srli_epi32(_mm512_mullo_epi32(v, mul), 22);
                            __m512i w2 = _mm512_permutex2var_epi32(B0, _mm512_srli_epi32(h2, 5), B1);
                            __m512i b2 = _mm512_srlv_epi32(w2, _mm512_and_si512(h2, c31));
                            __mmask16 mk = _mm512_test_epi32_mask(_mm512_and_si512(b1, b2), one);
                            while (mk) {
                                unsigned j = __builtin_ctz(mk); mk &= mk - 1;
                                uint64_t sv = (uint64_t)pp[i + j], x = sv - smin;
                                if ((bm[x >> 6] >> (x & 63)) & 1) proc(i + j, sv);
                            }
                        }
                    }
                } else if (use_bm) {
                    const int* bm32 = (const int*)bm;
                    const __m512i vsmin = _mm512_set1_epi32((int)(uint32_t)smin), v31 = _mm512_set1_epi32(31), one = _mm512_set1_epi32(1);
                    for (; i + 16 <= e; i += 16) {
                        __m512i v;
                        if constexpr (std::is_same_v<ET, uint16_t>) v = _mm512_cvtepu16_epi32(_mm256_loadu_si256((const __m256i*)(pp + i)));
                        else v = _mm512_loadu_si512((const void*)(pp + i));
                        __m512i x = _mm512_sub_epi32(v, vsmin);
                        __m512i g = _mm512_i32gather_epi32(_mm512_srli_epi32(x, 5), bm32, 4);
                        __mmask16 mk = _mm512_test_epi32_mask(_mm512_srlv_epi32(g, _mm512_and_si512(x, v31)), one);
                        while (mk) { unsigned j = __builtin_ctz(mk); mk &= mk - 1; proc(i + j, (uint64_t)pp[i + j]); }
                    }
                }
            }
#endif
            if (use_bm) {
                for (; i < e; i++) { uint64_t s = (uint64_t)pp[i], x = s - smin; if ((bm[x >> 6] >> (x & 63)) & 1) proc(i, s); }
            } else {
                for (; i < e; i++) { uint64_t s = (uint64_t)pp[i]; if (ph.get(s) >= 0) proc(i, s); }
            }
            if (sorted) { for (uint32_t t : S.touched) pos[t] = 0; S.touched.clear(); }
        });
    };
    pool.run(nch, scanf_);
    double t3 = now_us();

    // ---- merge: bucket by pump index (stable), then by day ----
    std::vector<uint32_t> cnt(K + 1, 0);
    size_t total = 0;
    for (auto& v : res) { total += v.size(); for (auto& x : v) cnt[x.k + 1]++; }
    for (uint32_t k = 0; k < K; k++) cnt[k + 1] += cnt[k];
    std::vector<const Ent*> all(total);
    for (auto& v : res) for (auto& x : v) all[cnt[x.k]++] = &x;
    if (!sorted) {
        std::sort(all.begin(), all.end(), [](const Ent* a, const Ent* b) { return a->k != b->k ? a->k < b->k : a->day < b->day; });
    }
    // In the sorted path, within one pump the entries come in chunk order and days ascend within a chunk and
    // across chunks, so (k, day) is non-decreasing; equal keys (a day split over chunks) are adjacent.
    // pump ids pre-formatted; date strings cached per day (filled lazily, races are benign: same bytes)
    std::vector<std::array<char, 24>> pidstr(K);
    std::vector<uint8_t> pidlen(K);
    for (uint32_t k = 0; k < K; k++) { char* e = format_int(pidv[k], pidstr[k].data()); *e++ = '|'; pidlen[k] = (uint8_t)(e - pidstr[k].data()); }
    const int64_t dlo = std::max(d1, r_day.min), dhi = std::min(d2 - 1, r_day.max);
    const bool dcache = dhi >= dlo && (uint64_t)(dhi - dlo) < total;
    std::vector<std::array<char, 11>> dstr;
    if (dcache) {  // filled completely before (possibly parallel) formatting
        dstr.resize((size_t)(dhi - dlo + 1));
        for (int64_t d = dlo; d <= dhi; d++) { auto& x = dstr[(size_t)(d - dlo)]; format_date(d, x.data()); x[10] = '|'; }
    }
    auto fmt = [&](size_t i0, size_t i1, char* p) -> char* {
        for (size_t i = i0; i < i1;) {
            Ent a = *all[i]; size_t j = i + 1;
            while (j < i1 && all[j]->k == a.k && all[j]->day == a.day) {
                const Ent& x = *all[j];
                a.n += x.n; a.flow += x.flow; a.pmax = std::max(a.pmax, x.pmax); a.power += x.power; j++;
            }
            i = j;
            memcpy(p, pidstr[a.k].data(), 24); p += pidlen[a.k];
            if (dcache) {
                memcpy(p, dstr[(size_t)(a.day - dlo)].data(), 11); p += 11;
            } else { p = format_date(a.day, p); *p++ = '|'; }
            p = format_int((int64_t)a.n, p); *p++ = '|';
            double avg = (double)a.flow / ((double)a.n * 100.0);
            p = std::to_chars(p, p + 40, avg).ptr; *p++ = '|';
            p = format_decimal(a.pmax, p); *p++ = '|';
            p = format_int(a.power, p); *p++ = '\n';
        }
        return p;
    };
    // pieces cut at pump boundaries
    std::vector<size_t> cut{0};
    const size_t PIECE = 1024;
    for (uint32_t k = 0; k < K; k++) if (cnt[k + 1] - cut.back() >= PIECE) cut.push_back(cnt[k + 1]);
    if (cut.back() != total) cut.push_back(total);
    const size_t npieces = cut.size() - 1;
    // worst-case bytes per merged row: 20+1 + 10+1 + 20+1 + 32+1 + 22+1 + 20+1 < 160
    if (pool.nt > 1 && npieces > 1) {
        std::vector<std::pair<char*, char*>> pieces(npieces);
        std::function<void(size_t, int)> ff = [&](size_t q, int) {
            size_t n = cut[q + 1] - cut[q];
            char* buf = (char*)malloc(n * 160 + 512);
            pieces[q] = {buf, fmt(cut[q], cut[q + 1], buf)};
        };
        pool.run(npieces, ff);
        for (auto& pc : pieces) fwrite(pc.first, 1, pc.second - pc.first, stdout);
    } else {
        static char obuf[1 << 18];
        for (size_t q = 0; q < npieces; q++) {
            // each piece is at most PIECE + (entries of one pump) rows; format in sub-ranges of <= 1024 entries
            for (size_t i0 = cut[q]; i0 < cut[q + 1];) {
                size_t i1 = std::min(cut[q + 1], i0 + 1024);
                // do not split a (k, day) group
                while (i1 < cut[q + 1] && all[i1]->k == all[i1 - 1]->k && all[i1]->day == all[i1 - 1]->day) i1++;
                if ((i1 - i0) * 160 + 512 > sizeof(obuf)) {
                    std::vector<char> big((i1 - i0) * 160 + 512);
                    char* e = fmt(i0, i1, big.data());
                    fwrite(big.data(), 1, e - big.data(), stdout);
                } else {
                    char* e = fmt(i0, i1, obuf);
                    fwrite(obuf, 1, e - obuf, stdout);
                }
                i0 = i1;
            }
        }
    }
    fflush(stdout);
    if (TIMING) { struct rusage ru; getrusage(RUSAGE_SELF, &ru); fprintf(stderr, "minflt %ld\n", ru.ru_minflt); }
    if (TIMING) fprintf(stderr, "open %.0f pumps %.0f scan %.0f out %.0f (K=%u nch=%lu TT=%d)\n", t1 - t0, t2 - t1, t3 - t2, now_us() - t3, K, (unsigned long)nch, TT);
    fflush(stderr);
    _exit(0);
}
