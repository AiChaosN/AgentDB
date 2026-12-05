// u2: old HX pumps with an expensive repair: who sees the most high-pressure readings?
//
// SELECT p.p_id, p.p_model, count(*) AS high_pressure
// FROM reading r JOIN pump p ON r.r_pump = p.p_id
// WHERE p.p_model LIKE 'HX-%' AND p.p_installed < DATE '2016-01-01' AND r.r_pressure > 420.00
//   AND p.p_id IN (SELECT v_pump FROM service WHERE v_kind = 'REPAIR' AND v_cost > 2000.00)
// GROUP BY p.p_id, p.p_model ORDER BY high_pressure DESC, p.p_id LIMIT 20;
//
// Plan (one pool of min(T,10) threads spawned as a binary tree at process start; a phase starts when all
// chunks of the previous phase are finished -- no thread-arrival barriers):
//   1. pump:    cand bitmap over the pump-key range  (p_model starts with "HX-" && p_installed < 2016-01-01)
//   2. service: qual bitmap |= cand[v_pump] for rows with v_kind = 'REPAIR' && v_cost > 2000.00
//   3. every thread builds its own rank directory over qual (popcount prefix per 64-bit word)
//   4. reading: r_pressure > 420.00 && qual[r_pump] -> per-thread cnt[rank(key)]++   (AVX-512 compress kernel)
//   5. main merges per-thread counts, top-20 by (count desc, p_id asc)
// Key of a pump id v is v - kmin, where [kmin,kmax] covers the exact min/max of p_id, r_pump and v_pump
// (recorded facts), so every bitmap probe is in-bounds by construction. If that range is too sparse for a
// bitmap, a general path (sorted ids + hash table) is used instead.
#include "store.h"

#include <immintrin.h>
#include <pthread.h>

#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

#include <sys/resource.h>

using namespace agentdb;

[[noreturn]] static void violated(const char* what) {
    fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    fflush(stderr);
    _exit(3);
}
[[noreturn]] static void fail(const std::string& what) {
    fprintf(stderr, "error: %s\n", what.c_str());
    fflush(stderr);
    _exit(1);
}

// ---------------------------------------------------------------------------------------------
// profiling (U2_PROF=1)
// ---------------------------------------------------------------------------------------------
static double now_ms() {
    return std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now().time_since_epoch()).count();
}
static bool PROF = false;
static double T0;
static void prof(const char* what) {
    if (!PROF) return;
    struct rusage ru;
    getrusage(RUSAGE_SELF, &ru);
    fprintf(stderr, "%8.3f ms  %-12s minflt=%ld\n", now_ms() - T0, what, ru.ru_minflt);
}

// ---------------------------------------------------------------------------------------------
// Minimal store opener: parses meta.txt like store.h does, but maps only the files of the columns
// this query touches (store.h maps every file of every column at open).
// ---------------------------------------------------------------------------------------------
// small files (dictionaries): read into heap memory (cheaper than mmap + first-touch fault)
static const void* read_file(const std::string& path, size_t expect_min, size_t* size_out = nullptr) {
    int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) fail("cannot open " + path);
    struct stat st;
    if (fstat(fd, &st) != 0) fail("cannot stat " + path);
    size_t n = (size_t)st.st_size;
    if (size_out) *size_out = n;
    if (n < expect_min) violated("store file shorter than its metadata implies");
    char* p = (char*)malloc(n + 64);
    size_t got = 0;
    while (got < n) {
        ssize_t r = ::read(fd, p + got, n - got);
        if (r <= 0) fail("read failed: " + path);
        got += (size_t)r;
    }
    ::close(fd);
    return p;
}
static const void* map_file(const std::string& path, size_t expect_min, size_t* size_out = nullptr) {
    int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) fail("cannot open " + path);
    struct stat st;
    if (fstat(fd, &st) != 0) fail("cannot stat " + path);
    size_t n = (size_t)st.st_size;
    if (size_out) *size_out = n;
    if (n < expect_min) violated("store file shorter than its metadata implies");
    if (n == 0) { ::close(fd); return nullptr; }
    void* p = mmap(nullptr, n, PROT_READ, MAP_SHARED, fd, 0);   // MAP_POPULATE measured: not faster
    ::close(fd);
    if (p == MAP_FAILED) fail("mmap failed: " + path);
    return p;
}

struct LiteStore {
    std::string dir;
    std::vector<Table> tables;
    bool (*wanted)(std::string_view table, std::string_view col) = nullptr;
    const Table& table(const char* n) const {
        for (auto& t : tables) if (t.name == n) return t;
        fail(std::string("no table ") + n);
    }
};

static int64_t to_i64(std::string_view v) {
    int64_t x = 0;
    auto r = std::from_chars(v.data(), v.data() + v.size(), x);
    if (r.ec != std::errc() || r.ptr != v.data() + v.size()) fail("bad number in meta.txt: " + std::string(v));
    return x;
}

static void parse_meta(LiteStore& S) {
    std::string path = S.dir + "/meta.txt";
    int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) fail("cannot open " + path);
    std::string buf;
    char tmp[65536];
    for (ssize_t n; (n = ::read(fd, tmp, sizeof tmp)) > 0;) buf.append(tmp, (size_t)n);
    ::close(fd);
    prof("meta-read");
    std::string_view all(buf);
    size_t pos = 0;
    std::vector<std::string_view> tok;
    while (pos < all.size()) {
        size_t nl = all.find('\n', pos);
        if (nl == std::string_view::npos) nl = all.size();
        std::string_view line = all.substr(pos, nl - pos);
        pos = nl + 1;
        tok.clear();
        size_t i = 0;
        while (i < line.size()) {
            while (i < line.size() && (line[i] == ' ' || line[i] == '\t' || line[i] == '\r')) i++;
            size_t j = i;
            while (j < line.size() && !(line[j] == ' ' || line[j] == '\t' || line[j] == '\r')) j++;
            if (j > i) tok.push_back(line.substr(i, j - i));
            i = j;
        }
        if (tok.empty() || tok[0][0] == '#') continue;
        if (tok[0] == "format") {
            if (tok.size() < 3 || tok[1] != "agentdb-pumps" || tok[2] != "1") violated("store format is not 'agentdb-pumps 1'");
            continue;
        }
        auto kv = [&](std::string_view key, std::string_view& out) {
            for (size_t k = 1; k < tok.size(); k++) {
                size_t e = tok[k].find('=');
                if (e != std::string_view::npos && tok[k].substr(0, e) == key) { out = tok[k].substr(e + 1); return true; }
            }
            return false;
        };
        auto I = [&](std::string_view key, int64_t def) {
            std::string_view v;
            return kv(key, v) ? to_i64(v) : def;
        };
        auto Sv = [&](std::string_view key) {
            std::string_view v;
            return kv(key, v) ? std::string(v) : std::string();
        };
        if (tok[0] == "table") {
            Table t;
            t.name = Sv("name");
            t.rows = (uint64_t)I("rows", 0);
            t.block_rows = (uint64_t)I("block_rows", 65536);
            t.nblocks = (uint64_t)I("nblocks", 0);
            std::string sk = Sv("sort_key"), cur;
            for (char ch : sk) { if (ch == ',') { t.sort_key.push_back(cur); cur.clear(); } else cur += ch; }
            if (!cur.empty()) t.sort_key.push_back(cur);
            S.tables.push_back(std::move(t));
        } else if (tok[0] == "col") {
            if (S.tables.empty()) fail("col line before table line in meta.txt");
            Table& t = S.tables.back();
            std::string_view nm;
            if (!kv("name", nm)) fail("col line without name in meta.txt");
            if (S.wanted && !S.wanted(t.name, nm)) continue;   // only the columns this query reads
            Column c;
            c.table = t.name; c.name = std::string(nm); c.type = Sv("type");
            c.rows = t.rows; c.nblocks = t.nblocks; c.block_rows = t.block_rows;
            std::string k = Sv("kind"), e = Sv("enc");
            c.kind = k == "int" ? Kind::Int : k == "decimal" ? Kind::Decimal : k == "date" ? Kind::Date
                   : k == "string" ? Kind::String : Kind::Char1;
            if (e == "seq") c.enc = Enc::Seq;
            else if (e == "for") c.enc = Enc::For;
            else if (e == "dict") c.enc = Enc::Dict;
            else if (e == "plain") c.enc = Enc::Plain;
            else if (e == "char1") c.enc = Enc::Char1;
            else violated("unknown column encoding in meta.txt");
            c.width = (int)I("width", 0);
            c.base = I("base", 0); c.min = I("min", 0); c.max = I("max", 0); c.ndv = I("ndv", -1);
            c.sorted = I("sorted", 0); c.strict = I("strict", 0); c.unique = I("unique", 0); c.dense = I("dense", 0);
            c.min_len = (uint32_t)I("min_len", 0); c.max_len = (uint32_t)I("max_len", 0); c.ascii = I("ascii", 0);
            c.off_width = (int)I("off_width", 0); c.dict_size = (uint32_t)I("dict_size", 0);
            t.cols.push_back(std::move(c));
        }
    }
}

// Map the files of one column (the ones a query needs: data / dictionary / plain strings; no zone maps,
// counts or spelling exceptions -- CATALOG 4.6: queries must ignore exceptions).
static void map_col(const LiteStore& S, Column& c) {
    std::string pre = S.dir + "/" + c.table + "/" + c.name;
    if (c.enc == Enc::For) {
        if (!(c.width == 1 || c.width == 2 || c.width == 4 || c.width == 8)) violated("For width not 1/2/4/8");
        c.data = map_file(pre + ".data", c.rows * (size_t)c.width);
    } else if (c.enc == Enc::Dict) {
        if (!(c.width == 1 || c.width == 2)) violated("Dict code width not 1/2");
        c.data = map_file(pre + ".data", c.rows * (size_t)c.width);
        size_t n = 0;
        c.dict_off = (const uint32_t*)read_file(pre + ".dictoff", ((size_t)c.dict_size + 1) * 4);
        c.dict_bytes = (const char*)read_file(pre + ".dictstr", 0, &n);
        if (c.dict_size && c.dict_off[c.dict_size] > n) violated("dictionary offsets beyond .dictstr");
    } else if (c.enc == Enc::Plain) {
        if (!(c.off_width == 4 || c.off_width == 8)) violated("Plain offset width not 4/8");
        size_t n = 0;
        c.off = map_file(pre + ".off", (c.rows + 1) * (size_t)c.off_width);
        c.bytes = (const char*)map_file(pre + ".str", 0, &n);
    } else if (c.enc == Enc::Char1) {
        c.data = map_file(pre + ".data", c.rows);
    }
}
static Column& mcol(LiteStore& S, const char* table, const char* name) {
    for (auto& t : S.tables)
        if (t.name == table)
            for (auto& c : t.cols)
                if (c.name == name) { map_col(S, c); return c; }
    fail(std::string("no column ") + table + "." + name);
}

// ---------------------------------------------------------------------------------------------
// threads: binary-tree spawn, spin waits
// ---------------------------------------------------------------------------------------------
static void spin_until(const std::atomic<int>& flag, int value) {
    unsigned spins = 0;
    while (flag.load(std::memory_order_acquire) != value) {
        _mm_pause();
        if (++spins > 2048) { sched_yield(); spins = 0; }
    }
}
struct alignas(64) Counter { std::atomic<uint64_t> v{0}; };
// A phase = n chunks handed out by `next`; `done` counts finished chunks. A thread waits for the
// previous phase's chunks to be finished (not for other threads to arrive), so a late-started thread
// never delays anybody.
struct Phase {
    alignas(64) std::atomic<uint64_t> next{0};
    alignas(64) std::atomic<uint64_t> done{0};
    uint64_t n = 0;
    void wait_done() const {
        unsigned spins = 0;
        while (done.load(std::memory_order_acquire) != n) {
            _mm_pause();
            if (++spins > 2048) { sched_yield(); spins = 0; }
        }
    }
};

static bool starts_hx(std::string_view s) { return s.size() >= 3 && s[0] == 'H' && s[1] == 'X' && s[2] == '-'; }

// ---------------------------------------------------------------------------------------------
// Shared query state
// ---------------------------------------------------------------------------------------------
struct Q {
    int T = 1;
    std::atomic<int> ready{0};       // 1 = bitmap path set up, 2 = workers must just exit
    std::atomic<int> done{0};        // workers finished
    LiteStore S;
    const Table *R = nullptr, *P = nullptr, *V = nullptr;
    const Column *p_id, *p_model, *p_inst, *v_pump, *v_kind, *v_cost, *r_pump, *r_press;
    uint64_t cost_lo = 0, press_lo = 0, inst_hi = 0;
    std::vector<uint8_t> model_ok;
    int64_t repair_code = -1;
    int64_t kmin = 0;
    uint64_t krange = 0, nwords = 0;
    uint64_t* cand = nullptr;        // nwords
    uint64_t* qual = nullptr;        // nwords
    char* scratch = nullptr;         // per thread: rank[nwords] + cnt[P.rows]
    size_t scratch_stride = 0;
    std::vector<uint32_t> Kof;       // K seen by each thread (all equal)
    uint64_t PCH = 4096, VCH = 8192, RCH = 16384;
    Phase ph_p, ph_v, ph_r;
    std::vector<uint8_t> used;       // thread wrote reading counters
    double tstart[256], tread[256], tend[256]; uint32_t nch[256];   // profiling only
    bool force_scalar = false;
};
static Q G;

static void* worker_entry(void* arg);
// All worker stacks come from one anonymous mapping made before any thread exists, so pthread_create
// does no mmap/mprotect of its own (those take the process-wide mmap lock and stalled the main thread).
static constexpr size_t STACK = 512 * 1024;
static char* g_stacks = nullptr;
static void spawn_children(int tid) {
    for (int c = 2 * tid + 1; c <= 2 * tid + 2; c++) {
        if (c >= G.T) break;
        pthread_attr_t at;
        pthread_attr_init(&at);
        pthread_attr_setdetachstate(&at, PTHREAD_CREATE_DETACHED);
        if (g_stacks) pthread_attr_setstack(&at, g_stacks + (size_t)(c - 1) * STACK, STACK);
        else pthread_attr_setstacksize(&at, STACK);
        pthread_t th;
        if (pthread_create(&th, &at, worker_entry, (void*)(intptr_t)c) != 0) fail("pthread_create failed");
        pthread_attr_destroy(&at);
    }
}

// ---------------------------------------------------------------------------------------------
// reading-scan kernels
// ---------------------------------------------------------------------------------------------
struct ScanCtx {
    const uint64_t* q64;
    const uint32_t* rank;
    uint32_t* cnt;
    uint32_t roff;   // key = stored r_pump + roff (mod 2^32)
};
static inline void hit(const ScanCtx& c, uint32_t k) {
    uint64_t w = c.q64[k >> 6];
    uint32_t g = c.rank[k >> 6] + (uint32_t)__builtin_popcountll(w & ((1ull << (k & 63)) - 1));
    c.cnt[g]++;
}

#if defined(__AVX512F__) && defined(__AVX512BW__) && defined(__AVX512VL__)
#define HAVE_AVX512 1
// pressure stored as uint16, pump stored as uint16 or uint32.  32 rows per step: compare pressures, compress
// the pump keys of the passing rows (~1/4) into an L1-resident buffer; every 2048 keys probe the bitmap with a
// branchless compaction of the (rare) hits, then count them.  (Measured 1T on s10: gather-based probe 19.5 ms,
// this 9.2 ms, pure streaming of both columns 6.4 ms.)
template <class PT>
static void scan_cmp(const PT* pump, const uint16_t* press, uint64_t b, uint64_t e, uint16_t plo, const ScanCtx& c) {
    constexpr size_t BUF = 2048;
    alignas(64) uint32_t buf[BUF + 64];
    uint32_t hb[BUF + 64];
    size_t n = 0;
    const uint64_t* q64 = c.q64;
    auto flush = [&]() {
        size_t m = 0;
        for (size_t j = 0; j < n; j++) {
            uint32_t k = buf[j];
            hb[m] = k;
            m += (q64[k >> 6] >> (k & 63)) & 1;
        }
        for (size_t j = 0; j < m; j++) hit(c, hb[j]);
        n = 0;
    };
    const __m512i vplo = _mm512_set1_epi16((short)plo);
    const __m512i vroff = _mm512_set1_epi32((int)c.roff);
    uint64_t i = b;
    for (; i + 32 <= e; i += 32) {
        __mmask32 pm = _mm512_cmpge_epu16_mask(_mm512_loadu_si512(press + i), vplo);
        __m512i k0, k1;
        if constexpr (sizeof(PT) == 2) {
            __m512i pu = _mm512_loadu_si512(pump + i);
            k0 = _mm512_add_epi32(_mm512_cvtepu16_epi32(_mm512_castsi512_si256(pu)), vroff);
            k1 = _mm512_add_epi32(_mm512_cvtepu16_epi32(_mm512_extracti64x4_epi64(pu, 1)), vroff);
        } else {
            k0 = _mm512_add_epi32(_mm512_loadu_si512(pump + i), vroff);
            k1 = _mm512_add_epi32(_mm512_loadu_si512(pump + i + 16), vroff);
        }
        _mm512_storeu_si512(buf + n, _mm512_maskz_compress_epi32((__mmask16)pm, k0));
        n += (size_t)__builtin_popcount(pm & 0xffffu);
        _mm512_storeu_si512(buf + n, _mm512_maskz_compress_epi32((__mmask16)(pm >> 16), k1));
        n += (size_t)__builtin_popcount(pm >> 16);
        if (n >= BUF) flush();
    }
    for (; i < e; i++)
        if (press[i] >= plo) buf[n++] = (uint32_t)pump[i] + c.roff;
    flush();
}
#endif

#ifdef HAVE_AVX512
// 16 stored values of an unsigned type, zero-extended to 32-bit lanes
static inline __m512i load16(const uint8_t* p) { return _mm512_cvtepu8_epi32(_mm_loadu_si128((const __m128i*)p)); }
static inline __m512i load16(const uint16_t* p) { return _mm512_cvtepu16_epi32(_mm256_loadu_si256((const __m256i*)p)); }
static inline __m512i load16(const uint32_t* p) { return _mm512_loadu_si512(p); }
// service rows [b,e): v_kind code == rc && v_cost stored >= clo -> key = v_pump stored + poff; if cand[key]: qual[key] = 1
template <class KT, class CT, class PT>
static void service_vec(const KT* kind, const CT* cost, const PT* vp, uint64_t b, uint64_t e, uint32_t rc, uint32_t clo,
                        uint32_t poff, const uint64_t* cand, uint64_t* qual) {
    constexpr size_t BUF = 1024;
    alignas(64) uint32_t buf[BUF + 32];
    size_t n = 0;
    auto flush = [&]() {
        for (size_t j = 0; j < n; j++) {
            uint32_t k = buf[j];
            if ((cand[k >> 6] >> (k & 63)) & 1) __atomic_fetch_or(&qual[k >> 6], 1ull << (k & 63), __ATOMIC_RELAXED);
        }
        n = 0;
    };
    const __m512i vrc = _mm512_set1_epi32((int)rc), vclo = _mm512_set1_epi32((int)clo), voff = _mm512_set1_epi32((int)poff);
    uint64_t i = b;
    for (; i + 16 <= e; i += 16) {
        __mmask16 m = _mm512_cmpeq_epi32_mask(load16(kind + i), vrc);
        m = _mm512_mask_cmpge_epu32_mask(m, load16(cost + i), vclo);
        _mm512_storeu_si512(buf + n, _mm512_maskz_compress_epi32(m, _mm512_add_epi32(load16(vp + i), voff)));
        n += (size_t)__builtin_popcount(m);
        if (n >= BUF) flush();
    }
    for (; i < e; i++)
        if ((uint32_t)kind[i] == rc && (uint32_t)cost[i] >= clo) buf[n++] = (uint32_t)vp[i] + poff;
    flush();
}
#endif

// generic scalar kernel: any For/Seq width of r_pump and r_pressure
template <class PA, class RA>
static void scan_generic(PA pump, RA press, uint64_t b, uint64_t e, uint64_t plo, const ScanCtx& c) {
    for (uint64_t i = b; i < e; i++) {
        uint32_t k = (uint32_t)((uint64_t)pump[i] + (uint64_t)c.roff);
        uint64_t w = c.q64[k >> 6];
        bool h = ((uint64_t)press[i] >= plo) & ((w >> (k & 63)) & 1);
        if (h) hit(c, k);
    }
}

// ---------------------------------------------------------------------------------------------
// the per-thread program of the bitmap path
// ---------------------------------------------------------------------------------------------
static void run(int tid) {
    Q& q = G;
    if (PROF && tid < 256) q.tstart[tid] = now_ms() - T0;
    const Column &p_id = *q.p_id, &p_model = *q.p_model, &p_inst = *q.p_inst;
    const Column &v_pump = *q.v_pump, &v_kind = *q.v_kind, &v_cost = *q.v_cost;
    const Column &r_pump = *q.r_pump, &r_press = *q.r_press;
    const uint64_t PR = q.P->rows, VR = q.V->rows, RR = q.R->rows;

    // phase 1: pump filter -> cand (one atomic OR per touched 64-bit word)
    const uint64_t idoff = (uint64_t)(p_id.base - q.kmin);
    for (uint64_t ch; (ch = q.ph_p.next.fetch_add(1, std::memory_order_relaxed)) < q.ph_p.n;) {
        uint64_t b = ch * q.PCH, e = std::min(PR, b + q.PCH);
        p_id.visit([&](auto id) {
            p_inst.visit([&](auto inst) {
                uint64_t curw = UINT64_MAX, acc = 0;
                auto put = [&](uint64_t k) {
                    uint64_t w = k >> 6;
                    if (w != curw) {
                        if (acc) __atomic_fetch_or(&q.cand[curw], acc, __ATOMIC_RELAXED);
                        curw = w;
                        acc = 0;
                    }
                    acc |= 1ull << (k & 63);
                };
                if (p_model.enc == Enc::Dict) {
                    p_model.visit_codes([&](auto code) {
                        const uint8_t* ok = q.model_ok.data();
                        for (uint64_t i = b; i < e; i++)
                            if (((uint64_t)inst[i] <= q.inst_hi) & ok[code[i]]) put((uint64_t)id[i] + idoff);
                    });
                } else {
                    for (uint64_t i = b; i < e; i++)
                        if ((uint64_t)inst[i] <= q.inst_hi && starts_hx(p_model.str(i))) put((uint64_t)id[i] + idoff);
                }
                if (acc) __atomic_fetch_or(&q.cand[curw], acc, __ATOMIC_RELAXED);
            });
        });
        q.ph_p.done.fetch_add(1, std::memory_order_release);
    }
    q.ph_p.wait_done();
    if (tid == 0) prof("pump");

    // phase 2: service filter & semi-join -> qual
    const uint64_t poff = (uint64_t)(v_pump.base - q.kmin);
    const uint64_t* cand = q.cand;
#ifdef HAVE_AVX512
    const bool svec = !q.force_scalar && v_kind.enc == Enc::Dict && v_kind.width == 1 && v_cost.enc == Enc::For &&
                      (v_cost.width == 2 || v_cost.width == 4) && v_pump.enc == Enc::For &&
                      (v_pump.width == 2 || v_pump.width == 4);
#endif
    for (uint64_t ch; (ch = q.ph_v.next.fetch_add(1, std::memory_order_relaxed)) < q.ph_v.n;) {
        uint64_t b = ch * q.VCH, e = std::min(VR, b + q.VCH);
#ifdef HAVE_AVX512
        if (svec) {
            const uint8_t* kind = (const uint8_t*)v_kind.data;
            const uint32_t rc = (uint32_t)q.repair_code, clo = (uint32_t)q.cost_lo, po = (uint32_t)poff;
            if (v_cost.width == 2) {
                if (v_pump.width == 2) service_vec(kind, (const uint16_t*)v_cost.data, (const uint16_t*)v_pump.data, b, e, rc, clo, po, cand, q.qual);
                else service_vec(kind, (const uint16_t*)v_cost.data, (const uint32_t*)v_pump.data, b, e, rc, clo, po, cand, q.qual);
            } else {
                if (v_pump.width == 2) service_vec(kind, (const uint32_t*)v_cost.data, (const uint16_t*)v_pump.data, b, e, rc, clo, po, cand, q.qual);
                else service_vec(kind, (const uint32_t*)v_cost.data, (const uint32_t*)v_pump.data, b, e, rc, clo, po, cand, q.qual);
            }
            q.ph_v.done.fetch_add(1, std::memory_order_release);
            continue;
        }
#endif
        v_pump.visit([&](auto vp) {
            v_cost.visit([&](auto cost) {
                if (v_kind.enc == Enc::Dict) {
                    v_kind.visit_codes([&](auto kind) {
                        using KT = std::decay_t<decltype(kind[0])>;
                        const KT rc = (KT)q.repair_code;
                        for (uint64_t i = b; i < e; i++) {
                            uint64_t k = (uint64_t)vp[i] + poff;
                            bool h = (kind[i] == rc) & ((uint64_t)cost[i] >= q.cost_lo) & ((cand[k >> 6] >> (k & 63)) & 1);
                            if (h) __atomic_fetch_or(&q.qual[k >> 6], 1ull << (k & 63), __ATOMIC_RELAXED);
                        }
                    });
                } else {
                    for (uint64_t i = b; i < e; i++) {
                        uint64_t k = (uint64_t)vp[i] + poff;
                        if ((uint64_t)cost[i] < q.cost_lo || !((cand[k >> 6] >> (k & 63)) & 1)) continue;
                        if (v_kind.str(i) != "REPAIR") continue;
                        __atomic_fetch_or(&q.qual[k >> 6], 1ull << (k & 63), __ATOMIC_RELAXED);
                    }
                }
            });
        });
        q.ph_v.done.fetch_add(1, std::memory_order_release);
    }
    q.ph_v.wait_done();
    if (tid == 0) prof("service");

    // phase 3: private rank directory
    uint32_t* rank = (uint32_t*)(q.scratch + (size_t)tid * q.scratch_stride);
    uint32_t* cnt = rank + ((q.nwords + 1 + 15) & ~(uint64_t)15);
    uint32_t K = 0;
    for (uint64_t w = 0; w < q.nwords; w++) {
        rank[w] = K;
        K += (uint32_t)__builtin_popcountll(q.qual[w]);
    }
    q.Kof[tid] = K;
    if (tid == 0) prof("rank");
    if (K == 0) return;

    // phase 4: reading scan
    ScanCtx sc{q.qual, rank, cnt, (uint32_t)(uint64_t)(r_pump.base - q.kmin)};
    const uint64_t plo = q.press_lo;
#ifdef HAVE_AVX512
    const bool vec = !q.force_scalar && r_pump.enc == Enc::For && (r_pump.width == 2 || r_pump.width == 4) &&
                     r_press.enc == Enc::For && r_press.width == 2;
#endif
    bool first = true;
    if (PROF && tid < 256) { q.tread[tid] = now_ms() - T0; q.nch[tid] = 0; }
    for (uint64_t ch; (ch = q.ph_r.next.fetch_add(1, std::memory_order_relaxed)) < q.ph_r.n;) {
        uint64_t b = ch * q.RCH, e = std::min(RR, b + q.RCH);
        if (first) { q.used[tid] = 1; first = false; }
#ifdef HAVE_AVX512
        if (vec) {
            if (r_pump.width == 2) scan_cmp((const uint16_t*)r_pump.data, (const uint16_t*)r_press.data, b, e, (uint16_t)plo, sc);
            else scan_cmp((const uint32_t*)r_pump.data, (const uint16_t*)r_press.data, b, e, (uint16_t)plo, sc);
        } else
#endif
            r_pump.visit([&](auto rp) { r_press.visit([&](auto pr) { scan_generic(rp, pr, b, e, plo, sc); }); });
        q.ph_r.done.fetch_add(1, std::memory_order_release);
        if (PROF && tid < 256) q.nch[tid]++;
    }
    if (PROF && tid < 256) q.tend[tid] = now_ms() - T0;
}

static void* worker_entry(void* arg) {
    int tid = (int)(intptr_t)arg;
    spawn_children(tid);
    unsigned spins = 0;
    int r;
    while ((r = G.ready.load(std::memory_order_acquire)) == 0) {
        _mm_pause();
        if (++spins > 2048) { sched_yield(); spins = 0; }
    }
    if (r == 1) run(tid);
    G.done.fetch_add(1, std::memory_order_acq_rel);
    return nullptr;
}

// ---------------------------------------------------------------------------------------------
// general path: pump ids too sparse for a bitmap (sorted candidate ids + open-addressing hash)
// ---------------------------------------------------------------------------------------------
struct IdHash {
    std::vector<int64_t> keys;   // 0 = empty (all key values are positive by contract; checked)
    std::vector<uint32_t> vals;
    uint64_t mask = 0;
    void init(size_t n) {
        size_t cap = 16;
        while (cap < 2 * n + 16) cap <<= 1;
        keys.assign(cap, 0);
        vals.assign(cap, 0);
        mask = cap - 1;
    }
    static uint64_t h(int64_t k) { return ((uint64_t)k * 0x9E3779B97F4A7C15ull) >> 17; }
    void put(int64_t k, uint32_t v) {
        uint64_t i = h(k) & mask;
        while (keys[i] != 0 && keys[i] != k) i = (i + 1) & mask;
        keys[i] = k;
        vals[i] = v;
    }
    int64_t get(int64_t k) const {
        uint64_t i = h(k) & mask;
        while (keys[i] != 0) {
            if (keys[i] == k) return vals[i];
            i = (i + 1) & mask;
        }
        return -1;
    }
};

struct Res { uint64_t cnt; int64_t id; };

static std::vector<Res> run_general(Q& q) {
    const Column &p_id = *q.p_id, &p_model = *q.p_model, &p_inst = *q.p_inst;
    const Column &v_pump = *q.v_pump, &v_kind = *q.v_kind, &v_cost = *q.v_cost;
    const Column &r_pump = *q.r_pump, &r_press = *q.r_press;
    if (p_id.min <= 0 || r_pump.min <= 0 || v_pump.min <= 0) violated("key column with non-positive value");
    const int T = q.T;
    // 1. candidate pump ids
    std::vector<std::vector<int64_t>> part(T);
    const uint64_t PR = q.P->rows;
    const uint64_t pch = 65536, npch = (PR + pch - 1) / pch;
    parallel_for(npch, T, [&](size_t ch, int tid) {
        uint64_t b = ch * pch, e = std::min(PR, b + pch);
        for (uint64_t i = b; i < e; i++) {
            if ((uint64_t)(p_inst.get(i) - p_inst.base) > q.inst_hi) continue;
            bool ok = p_model.enc == Enc::Dict ? q.model_ok[p_model.code(i)] : starts_hx(p_model.str(i));
            if (ok) part[tid].push_back(p_id.get(i));
        }
    });
    std::vector<int64_t> cid;
    for (auto& v : part) cid.insert(cid.end(), v.begin(), v.end());
    std::sort(cid.begin(), cid.end());
    // 2. semi-join with service
    std::vector<std::atomic<uint8_t>> flag(cid.size());
    for (auto& f : flag) f.store(0, std::memory_order_relaxed);
    const uint64_t VR = q.V->rows, vch = 65536, nvch = (VR + vch - 1) / vch;
    parallel_for(nvch, T, [&](size_t ch, int) {
        uint64_t b = ch * vch, e = std::min(VR, b + vch);
        for (uint64_t i = b; i < e; i++) {
            if ((uint64_t)(v_cost.get(i) - v_cost.base) < q.cost_lo) continue;
            bool rep = v_kind.enc == Enc::Dict ? (int64_t)v_kind.code(i) == q.repair_code : v_kind.str(i) == "REPAIR";
            if (!rep) continue;
            int64_t v = v_pump.get(i);
            auto it = std::lower_bound(cid.begin(), cid.end(), v);
            if (it != cid.end() && *it == v) flag[it - cid.begin()].store(1, std::memory_order_relaxed);
        }
    });
    std::vector<int64_t> qid;
    for (size_t j = 0; j < cid.size(); j++) if (flag[j].load(std::memory_order_relaxed)) qid.push_back(cid[j]);
    const uint32_t K = (uint32_t)qid.size();
    if (K == 0) return {};
    IdHash H;
    H.init(K);
    for (uint32_t g = 0; g < K; g++) H.put(qid[g], g);
    // 3. reading scan
    std::vector<std::vector<uint64_t>> cnt(T);
    const uint64_t RR = q.R->rows, rch = 65536, nrch = (RR + rch - 1) / rch;
    parallel_for(nrch, T, [&](size_t ch, int tid) {
        auto& c = cnt[tid];
        if (c.empty()) c.assign(K, 0);
        uint64_t b = ch * rch, e = std::min(RR, b + rch);
        r_pump.visit([&](auto rp) {
            r_press.visit([&](auto pr) {
                for (uint64_t i = b; i < e; i++) {
                    if ((uint64_t)pr[i] < q.press_lo) continue;
                    int64_t g = H.get(r_pump.base + (int64_t)rp[i]);
                    if (g >= 0) c[g]++;
                }
            });
        });
    });
    std::vector<Res> res;
    for (uint32_t g = 0; g < K; g++) {
        uint64_t s = 0;
        for (int t = 0; t < T; t++) if (!cnt[t].empty()) s += cnt[t][g];
        if (s) res.push_back({s, qid[g]});
    }
    return res;
}

// ---------------------------------------------------------------------------------------------
int main(int argc, char** argv) {
    PROF = getenv("U2_PROF") != nullptr;
    T0 = now_ms();
    prof("main");
    if (argc < 3) { fprintf(stderr, "usage: %s <store_dir> <num_threads>\n", argv[0]); return 2; }
    int T = atoi(argv[2]);
    if (T < 1) T = 1;
    if (T > 4096) T = 4096;
    // The scans are memory-bandwidth bound: measured on this machine, 8-12 workers beat 32 on both the dev
    // and the 10x store (spawn cost + SMT/bandwidth contention).  Never more than the allowed T.
    {
        int cap = 10;
        if (const char* c = getenv("U2_CAP")) cap = atoi(c);
        if (cap >= 1 && T > cap) T = cap;
    }
    Q& q = G;
    q.T = T;
    q.used.assign(T, 0);
    q.Kof.assign(T, 0);
    const bool force_general = getenv("U2_FORCE_GENERAL") != nullptr;
    q.force_scalar = getenv("U2_FORCE_SCALAR") != nullptr;
    if (T > 1) {
        void* st = mmap(nullptr, (size_t)(T - 1) * STACK, PROT_READ | PROT_WRITE,
                        MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE | MAP_STACK, -1, 0);
        if (st != MAP_FAILED) g_stacks = (char*)st;
    }
    spawn_children(0);   // workers start while main thread sets up; they wait for q.ready

    auto finish_empty = [&]() {
        q.ready.store(2, std::memory_order_release);
        fflush(stdout);
        _exit(0);
    };

    q.S.dir = argv[1];
    q.S.wanted = [](std::string_view t, std::string_view c) {
        if (t == "pump") return c == "p_id" || c == "p_model" || c == "p_installed";
        if (t == "service") return c == "v_pump" || c == "v_kind" || c == "v_cost";
        if (t == "reading") return c == "r_pump" || c == "r_pressure";
        return false;
    };
    parse_meta(q.S);
    prof("meta");
    q.R = &q.S.table("reading"); q.P = &q.S.table("pump"); q.V = &q.S.table("service");
    q.p_id = &mcol(q.S, "pump", "p_id"); q.p_model = &mcol(q.S, "pump", "p_model"); q.p_inst = &mcol(q.S, "pump", "p_installed");
    q.v_pump = &mcol(q.S, "service", "v_pump"); q.v_kind = &mcol(q.S, "service", "v_kind"); q.v_cost = &mcol(q.S, "service", "v_cost");
    q.r_pump = &mcol(q.S, "reading", "r_pump"); q.r_press = &mcol(q.S, "reading", "r_pressure");
    prof("open");
    const Column &p_id = *q.p_id, &p_model = *q.p_model, &p_inst = *q.p_inst;
    const Column &v_pump = *q.v_pump, &v_kind = *q.v_kind, &v_cost = *q.v_cost;
    const Column &r_pump = *q.r_pump, &r_press = *q.r_press;

    for (const Column* c : {&p_id, &p_inst, &v_pump, &v_cost, &r_pump, &r_press})
        if (!(c->enc == Enc::For || c->enc == Enc::Seq) || !c->is_numeric()) violated("numeric column not For/Seq encoded");
    if (!(p_model.enc == Enc::Dict || p_model.enc == Enc::Plain)) violated("p_model not Dict/Plain");
    if (!(v_kind.enc == Enc::Dict || v_kind.enc == Enc::Plain)) violated("v_kind not Dict/Plain");

    if (q.P->rows == 0 || q.V->rows == 0 || q.R->rows == 0) finish_empty();

    // ---- constants in the stored domain (thresholds clamped to the column's exact [min,max]) ----
    const int64_t INST_LT = date("2016-01-01");   // p_installed <  2016-01-01
    const int64_t COST_GT = 200000;               // v_cost      >  2000.00 (cents)
    const int64_t PRESS_GT = 42000;               // r_pressure  >  420.00  (cents)
    if (p_inst.min >= INST_LT || v_cost.max <= COST_GT || r_press.max <= PRESS_GT) finish_empty();
    q.cost_lo = (uint64_t)(std::max(COST_GT + 1, v_cost.min) - v_cost.base);      // stored >= cost_lo
    q.press_lo = (uint64_t)(std::max(PRESS_GT + 1, r_press.min) - r_press.base);  // stored >= press_lo
    q.inst_hi = (uint64_t)(std::min(INST_LT - 1, p_inst.max) - p_inst.base);      // stored <= inst_hi

    if (p_model.enc == Enc::Dict) {
        q.model_ok.assign(p_model.dict_size + 1, 0);
        bool any = false;
        for (uint32_t c = 0; c < p_model.dict_size; c++) any |= (q.model_ok[c] = starts_hx(p_model.dict_entry(c)));
        if (!any) finish_empty();
    }
    if (v_kind.enc == Enc::Dict) {
        q.repair_code = v_kind.find_code("REPAIR");
        if (q.repair_code < 0) finish_empty();
    }

    // ---- key range: union of the exact [min,max] of p_id, r_pump, v_pump ----
    const int64_t kmin = std::min({p_id.min, r_pump.min, v_pump.min});
    const int64_t kmax = std::max({p_id.max, r_pump.max, v_pump.max});
    const unsigned __int128 span = (unsigned __int128)((__int128)kmax - (__int128)kmin) + 1;
    const uint64_t KLIMIT = std::min<uint64_t>(std::max<uint64_t>(1ull << 24, 32ull * q.P->rows), 1ull << 31);
    std::vector<Res> res;
    if (force_general || span > KLIMIT) {
        // general path: let the pool exit, then use fresh threads (never more than T alive)
        q.ready.store(2, std::memory_order_release);
        spin_until(q.done, T - 1);
        res = run_general(q);
        prof("general");
    } else {
        q.kmin = kmin;
        q.krange = (uint64_t)span;
        q.nwords = (q.krange + 63) / 64;
        // bitmaps + per-thread scratch (rank directory + counters) in one lazily-zeroed anonymous mapping
        const size_t bm = ((q.nwords * 8 + 63) & ~(size_t)63);
        q.scratch_stride = (((q.nwords + 1 + 15) & ~(uint64_t)15) * 4 + (size_t)q.P->rows * 4 + 4095) & ~(size_t)4095;
        size_t total = 2 * bm + (size_t)T * q.scratch_stride;
        total = (total + 4095) & ~(size_t)4095;
        char* mem = (char*)mmap(nullptr, total, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
        if (mem == MAP_FAILED) fail("mmap scratch failed");
        q.cand = (uint64_t*)mem;
        q.qual = (uint64_t*)(mem + bm);
        q.scratch = mem + 2 * bm;
        q.ph_p.n = (q.P->rows + q.PCH - 1) / q.PCH;
        q.ph_v.n = (q.V->rows + q.VCH - 1) / q.VCH;
        q.ph_r.n = (q.R->rows + q.RCH - 1) / q.RCH;
        prof("setup");
        q.ready.store(1, std::memory_order_release);
        run(0);
        const uint32_t K = q.Kof[0];
        if (K) q.ph_r.wait_done();   // all reading chunks finished (their counters are visible)
        prof("reading");
        if (K) {
            std::vector<uint64_t> tot(K, 0);
            const size_t cnt_off = ((q.nwords + 1 + 15) & ~(uint64_t)15);
            for (int t = 0; t < T; t++) {
                if (!q.used[t]) continue;
                const uint32_t* c = (const uint32_t*)(q.scratch + (size_t)t * q.scratch_stride) + cnt_off;
                for (uint32_t g = 0; g < K; g++) tot[g] += c[g];
            }
            res.reserve(K);
            uint32_t g = 0;
            for (uint64_t w = 0; w < q.nwords; w++) {
                uint64_t x = q.qual[w];
                while (x) {
                    int b = __builtin_ctzll(x);
                    x &= x - 1;
                    if (tot[g]) res.push_back({tot[g], kmin + (int64_t)(w * 64 + (uint64_t)b)});
                    g++;
                }
            }
        }
    }

    // ---- top 20 + output ----
    size_t L = std::min<size_t>(20, res.size());
    std::partial_sort(res.begin(), res.begin() + L, res.end(), [](const Res& a, const Res& b) {
        return a.cnt != b.cnt ? a.cnt > b.cnt : a.id < b.id;
    });
    res.resize(L);
    std::vector<uint64_t> rowof(L, UINT64_MAX);
    if (p_id.dense) {
        for (size_t j = 0; j < L; j++) rowof[j] = (uint64_t)(res[j].id - p_id.base);
    } else if (L) {
        p_id.visit([&](auto id) {
            for (uint64_t i = 0; i < q.P->rows; i++) {
                int64_t v = p_id.base + (int64_t)id[i];
                for (size_t j = 0; j < L; j++) if (res[j].id == v) rowof[j] = i;
            }
        });
    }
    std::string out;
    char buf[64];
    for (size_t j = 0; j < L; j++) {
        if (rowof[j] >= q.P->rows) violated("result pump id not found in pump");
        char* o = format_int(res[j].id, buf);
        *o++ = '|';
        out.append(buf, (size_t)(o - buf));
        out.append(p_model.str(rowof[j]));
        o = buf;
        *o++ = '|';
        o = format_int((int64_t)res[j].cnt, o);
        *o++ = '\n';
        out.append(buf, (size_t)(o - buf));
    }
    fwrite(out.data(), 1, out.size(), stdout);
    fflush(stdout);
    prof("done");
    if (PROF) for (int t = 0; t < std::min(T, 256); t++) fprintf(stderr, "  t%-2d start=%.3f read=%.3f end=%.3f chunks=%u\n", t, q.tstart[t], q.tread[t], q.tend[t], q.nch[t]);
    _exit(0);
}
