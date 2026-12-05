// u3: sites on clay or peat: recent service spend vs. anomalies (running but zero power)
//
// SELECT s.s_id, s.s_name, sv.n_service, sv.cost, an.n_anom
// FROM site s
// JOIN (SELECT p.p_site site, count(*) n_service, sum(v.v_cost) cost FROM service v JOIN pump p ON v.v_pump = p.p_id
//       WHERE v.v_day >= DATE '2025-01-01' GROUP BY p.p_site) sv ON sv.site = s.s_id
// JOIN (SELECT p.p_site site, count(*) n_anom FROM reading r JOIN pump p ON r.r_pump = p.p_id
//       WHERE r.r_state = 'R' AND r.r_power = 0 GROUP BY p.p_site) an ON an.site = s.s_id
// WHERE s.s_soil IN ('C','P')
// ORDER BY an.n_anom DESC, sv.cost DESC, s.s_id LIMIT 25;
//
// Plan
//  * open only the 11 columns the query needs (own meta.txt parser; store.h's Column type and accessors are reused)
//  * qualifying sites (soil C/P) get a compact group id; pump key -> group via two array lookups when p_id and
//    s_id are dense (Seq), otherwise via an array over the p_id range or a hash map
//  * one parallel phase over chunks of service (v_day >= 2025-01-01, zone maps) and reading
//    (r_state = 'R' AND r_power = 0 with AVX-512 masks on the two narrow columns, pump looked up only on hits);
//    per-thread group arrays, then a parallel merge by group slice
//  * groups with both aggregates non-empty -> top 25 -> print
//  * threads are spawned as a tree, their number adapts to the bytes scanned; static binary; _exit at the end
#include "/path/to/AgentDB/ProbeExp/b3_pumps/published/store.h"

#include <immintrin.h>
#include <pthread.h>
#include <sched.h>
#include <time.h>
#include <cerrno>

#include <functional>
#include <unordered_map>

using namespace agentdb;
typedef __int128 i128;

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
static double now_ms() {
    timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return t.tv_sec * 1e3 + t.tv_nsec / 1e6;
}

// =============================================================================================
// Minimal store opener: parses meta.txt like store.h does, maps only the files of needed columns.
// =============================================================================================
static const void* map_file(const std::string& path, size_t need) {
    int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) fail("cannot open " + path);
    struct stat sb;
    if (fstat(fd, &sb) != 0) fail("cannot stat " + path);
    size_t n = (size_t)sb.st_size;
    if (n < need) violated("store file shorter than its metadata implies");
    if (n == 0) { ::close(fd); return nullptr; }
    void* p = mmap(nullptr, n, PROT_READ, MAP_SHARED, fd, 0);
    ::close(fd);
    if (p == MAP_FAILED) fail("mmap failed: " + path);
    return p;
}

struct KV {
    std::vector<std::pair<std::string_view, std::string_view>> kv;
    std::string_view get(std::string_view k) const {
        for (auto& p : kv) if (p.first == k) return p.second;
        return {};
    }
    int64_t I(std::string_view k, int64_t def = 0) const {
        std::string_view v = get(k);
        if (v.empty()) return def;
        return std::strtoll(std::string(v).c_str(), nullptr, 10);
    }
};

static std::vector<Table> parse_meta(const std::string& dir) {
    std::string meta;
    {
        int fd = ::open((dir + "/meta.txt").c_str(), O_RDONLY);
        if (fd < 0) fail("cannot open " + dir + "/meta.txt");
        char buf[65536];
        ssize_t r;
        while ((r = ::read(fd, buf, sizeof buf)) > 0) meta.append(buf, (size_t)r);
        ::close(fd);
    }
    std::vector<Table> tables;
    size_t pos = 0;
    while (pos < meta.size()) {
        size_t eol = meta.find('\n', pos);
        if (eol == std::string::npos) eol = meta.size();
        std::string_view line(meta.data() + pos, eol - pos);
        pos = eol + 1;
        // tokenize
        std::vector<std::string_view> tok;
        size_t i = 0;
        while (i < line.size()) {
            while (i < line.size() && (line[i] == ' ' || line[i] == '\t' || line[i] == '\r')) i++;
            size_t s = i;
            while (i < line.size() && !(line[i] == ' ' || line[i] == '\t' || line[i] == '\r')) i++;
            if (i > s) tok.push_back(line.substr(s, i - s));
        }
        if (tok.empty() || tok[0][0] == '#') continue;
        if (tok[0] == "format") {
            if (tok.size() < 3 || tok[1] != "agentdb-pumps" || tok[2] != "1") violated("store format is not 'agentdb-pumps 1'");
            continue;
        }
        KV m;
        for (size_t k = 1; k < tok.size(); k++) {
            size_t e = tok[k].find('=');
            if (e != std::string_view::npos) m.kv.emplace_back(tok[k].substr(0, e), tok[k].substr(e + 1));
        }
        if (tok[0] == "table") {
            Table t;
            t.name = std::string(m.get("name"));
            t.rows = (uint64_t)m.I("rows");
            t.block_rows = (uint64_t)m.I("block_rows", 65536);
            t.nblocks = (uint64_t)m.I("nblocks");
            tables.push_back(std::move(t));
        } else if (tok[0] == "col") {
            if (tables.empty()) fail("meta.txt: col before table");
            Table& t = tables.back();
            Column c;
            c.table = t.name; c.name = std::string(m.get("name")); c.type = std::string(m.get("type"));
            c.rows = t.rows; c.nblocks = t.nblocks; c.block_rows = t.block_rows;
            std::string_view k = m.get("kind"), e = m.get("enc");
            c.kind = k == "int" ? Kind::Int : k == "decimal" ? Kind::Decimal : k == "date" ? Kind::Date
                   : k == "string" ? Kind::String : Kind::Char1;
            c.enc = e == "seq" ? Enc::Seq : e == "for" ? Enc::For : e == "dict" ? Enc::Dict
                  : e == "plain" ? Enc::Plain : Enc::Char1;
            c.width = (int)m.I("width");
            c.base = m.I("base"); c.min = m.I("min"); c.max = m.I("max"); c.ndv = m.I("ndv", -1);
            c.sorted = m.I("sorted"); c.strict = m.I("strict"); c.unique = m.I("unique"); c.dense = m.I("dense");
            c.min_len = (uint32_t)m.I("min_len"); c.max_len = (uint32_t)m.I("max_len"); c.ascii = m.I("ascii");
            c.off_width = (int)m.I("off_width"); c.dict_size = (uint32_t)m.I("dict_size");
            t.cols.push_back(std::move(c));
        }
    }
    return tables;
}

// Map the files of one column: values (data / off+str / dict), optionally the zone map and the counts.
static void map_col(const std::string& dir, const Column& cc, bool zmap, bool cnt) {
    Column& c = const_cast<Column&>(cc);
    std::string pre = dir + "/" + c.table + "/" + c.name;
    uint64_t R = c.rows;
    if (c.enc == Enc::For || c.enc == Enc::Dict || c.enc == Enc::Char1) {
        if (c.enc == Enc::For && !(c.width == 1 || c.width == 2 || c.width == 4 || c.width == 8)) violated("unexpected FOR width");
        if (c.enc == Enc::Dict && !(c.width == 1 || c.width == 2)) violated("unexpected dict code width");
        c.data = map_file(pre + ".data", R * (uint64_t)(c.enc == Enc::Char1 ? 1 : c.width));
    }
    if (c.enc == Enc::Plain) {
        if (!(c.off_width == 4 || c.off_width == 8)) violated("unexpected offset width");
        c.off = map_file(pre + ".off", (R + 1) * (uint64_t)c.off_width);
        c.bytes = (const char*)map_file(pre + ".str", 0);
    }
    if (c.enc == Enc::Dict) {
        c.dict_off = (const uint32_t*)map_file(pre + ".dictoff", 4 * ((uint64_t)c.dict_size + 1));
        c.dict_bytes = (const char*)map_file(pre + ".dictstr", 0);
    }
    if (zmap && c.is_numeric()) c.zmap = (const int64_t*)map_file(pre + ".zmap", 16 * c.nblocks);
    if (cnt && c.enc == Enc::Dict) c.counts = (const uint64_t*)map_file(pre + ".cnt", 8 * (uint64_t)c.dict_size);
    if (cnt && c.enc == Enc::Char1) c.counts = (const uint64_t*)map_file(pre + ".cnt", 8 * 256);
    // spelling exceptions (.exc) are ignored on purpose (CATALOG 4.6: they never change a value)
}
static void pread_full(int fd, void* buf, size_t len, uint64_t off) {
    char* p = (char*)buf;
    while (len) {
        ssize_t r = ::pread(fd, p, len, (off_t)off);
        if (r < 0 && errno == EINTR) continue;
        if (r <= 0) fail("pread failed or file too short");
        p += r; len -= (size_t)r; off += (uint64_t)r;
    }
}
static const Table& find_table(const std::vector<Table>& ts, std::string_view n) {
    for (auto& t : ts) if (t.name == n) return t;
    fail("no table " + std::string(n));
}

// =============================================================================================
// Accessors
// =============================================================================================
// Generic numeric accessor (switch per call, perfectly predictable; used only on selected rows).
struct Acc {
    const void* p = nullptr;
    int w = 0;  // 0 = Seq
    int64_t base = 0;
    Acc() = default;
    explicit Acc(const Column& c) {
        if (c.enc == Enc::Seq) w = 0;
        else if (c.enc == Enc::For) { w = c.width; p = c.data; }
        else violated("numeric column with non-numeric encoding");
        base = c.base;
    }
    inline int64_t get(uint64_t i) const {
        switch (w) {
            case 0: return base + (int64_t)i;
            case 1: return base + (int64_t)((const uint8_t*)p)[i];
            case 2: return base + (int64_t)((const uint16_t*)p)[i];
            case 4: return base + (int64_t)((const uint32_t*)p)[i];
            default: return base + (int64_t)((const uint64_t*)p)[i];
        }
    }
};

template <class F> static inline void visit_acc(const Acc& a, F&& f) {
    switch (a.w) {
        case 0: f(SeqAcc{}); break;
        case 1: f((const uint8_t*)a.p); break;
        case 2: f((const uint16_t*)a.p); break;
        case 4: f((const uint32_t*)a.p); break;
        default: f((const uint64_t*)a.p); break;
    }
}

// pump key -> group id of its site (-1: site not on clay/peat)
struct Resolver {
    int mode = 0;  // 0: p_id & s_id dense (two array lookups), 1: array over the p_id range, 2: hash map
    Acc psite;
    int64_t pbase = 0, sbase = 0;
    const int32_t* site_grp = nullptr;
    const int32_t* arr = nullptr;
    int64_t amin = 0;
    uint64_t alen = 0;
    const std::unordered_map<int64_t, int32_t>* h = nullptr;

    inline int32_t operator()(int64_t pkey) const {
        if (__builtin_expect(mode == 0, 1)) return site_grp[psite.get((uint64_t)(pkey - pbase)) - sbase];
        if (mode == 1) {
            uint64_t k = (uint64_t)(pkey - amin);
            if (k >= alen || arr[k] == -2) violated("foreign key to pump without matching p_id");
            return arr[k];
        }
        auto it = h->find(pkey);
        if (it == h->end()) violated("foreign key to pump without matching p_id");
        return it->second;
    }
};

// =============================================================================================
// Kernels
// =============================================================================================
// reading rows [b,e) with state == sv && power == pv (stored domain) -> anom[group]++
// Groups 0..G-1 are the qualifying sites; non-qualifying hits go to one of 8 dummy slots G..G+7 (branch-free,
// rotating so that the dummy updates do not form one long store-to-load dependency chain).
static inline size_t slot(int32_t g, size_t G, uint64_t j) { return g >= 0 ? (size_t)g : G + (j & 7); }

template <class ST, class PA>
static void scan_reading(const ST* state, PA power, uint64_t b, uint64_t e, uint32_t sv, uint64_t pv,
                         const Acc& pump, const Resolver& R, uint64_t* anom, size_t G) {
    for (uint64_t i = b; i < e; i++) {
        if ((uint32_t)state[i] == sv && (uint64_t)power[i] == pv) anom[slot(R(pump.get(i)), G, i)]++;
    }
}

#if defined(__AVX512BW__)
template <class PT> static inline uint64_t power_mask64(const PT* p, uint64_t i, __m512i v);
template <> inline uint64_t power_mask64<uint8_t>(const uint8_t* p, uint64_t i, __m512i v) {
    return _mm512_cmpeq_epi8_mask(_mm512_loadu_si512(p + i), v);
}
template <> inline uint64_t power_mask64<uint16_t>(const uint16_t* p, uint64_t i, __m512i v) {
    uint64_t m0 = _mm512_cmpeq_epi16_mask(_mm512_loadu_si512(p + i), v);
    uint64_t m1 = _mm512_cmpeq_epi16_mask(_mm512_loadu_si512(p + i + 32), v);
    return m0 | (m1 << 32);
}
template <> inline uint64_t power_mask64<uint32_t>(const uint32_t* p, uint64_t i, __m512i v) {
    uint64_t m = 0;
    for (int k = 0; k < 4; k++) m |= (uint64_t)_mm512_cmpeq_epi32_mask(_mm512_loadu_si512(p + i + 16 * k), v) << (16 * k);
    return m;
}
template <class PT> static inline __m512i bcast(uint64_t pv);
template <> inline __m512i bcast<uint8_t>(uint64_t pv) { return _mm512_set1_epi8((char)pv); }
template <> inline __m512i bcast<uint16_t>(uint64_t pv) { return _mm512_set1_epi16((short)pv); }
template <> inline __m512i bcast<uint32_t>(uint64_t pv) { return _mm512_set1_epi32((int)pv); }

// state/power point at the chunk's first row (mmap + b, or a pread buffer); hit(row) for every match
template <class PT, class H>
static inline void reading_loop(const uint8_t* state, const PT* power, uint64_t n, uint64_t rowbase, uint32_t sv,
                                uint64_t pv, H&& hit) {
    const __m512i vs = _mm512_set1_epi8((char)sv);
    const __m512i vp = bcast<PT>(pv);
    uint64_t i = 0;
    for (; i + 64 <= n; i += 64) {
        uint64_t m = _mm512_cmpeq_epi8_mask(_mm512_loadu_si512(state + i), vs) & power_mask64<PT>(power, i, vp);
        while (m) {
            hit(rowbase + i + (uint64_t)__builtin_ctzll(m));
            m &= m - 1;
        }
    }
    for (; i < n; i++)
        if (state[i] == sv && (uint64_t)power[i] == pv) hit(rowbase + i);
}
template <class PT>
static void scan_reading_avx(const uint8_t* state, const PT* power, uint64_t n, uint64_t rowbase, uint32_t sv,
                             uint64_t pv, const Acc& pump, const Resolver& R, uint64_t* anom, size_t G) {
    if (R.mode == 0) {  // typed pump access
        const int32_t* sg = R.site_grp - R.sbase;
        const int64_t pb = pump.base - R.pbase;
        const Acc& ps = R.psite;
        visit_acc(pump, [&](auto up) {
            reading_loop<PT>(state, power, n, rowbase, sv, pv, [&](uint64_t j) {
                anom[slot(sg[ps.get((uint64_t)(pb + (int64_t)up[j]))], G, j)]++;
            });
        });
    } else {
        reading_loop<PT>(state, power, n, rowbase, sv, pv, [&](uint64_t j) { anom[slot(R(pump.get(j)), G, j)]++; });
    }
}
#endif

// service rows [b,e) (e-b <= CH) with day >= dv (stored domain) -> nsvc[group]++, cost[group] += v_cost
// pass 1: selection vector of row offsets (AVX-512 compress for 16-bit days), pass 2: branch-free aggregation
template <class CT, class DA>
static void scan_service(DA day, uint64_t b, uint64_t e, uint64_t dv, bool all, const Acc& vpump, const Acc& vcost,
                         const Resolver& R, uint64_t* nsvc, CT* cost, size_t G, uint32_t* idx) {
    uint32_t n = 0;
    const uint32_t len = (uint32_t)(e - b);
    if (all) {
        for (uint32_t k = 0; k < len; k++) idx[k] = k;
        n = len;
    } else {
        uint32_t k = 0;
#if defined(__AVX512BW__)
        if constexpr (std::is_same_v<DA, const uint16_t*>) {
            const __m512i vdv = _mm512_set1_epi16((short)dv);
            const __m512i iota = _mm512_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15);
            for (; k + 32 <= len; k += 32) {
                uint32_t m = _mm512_cmpge_epu16_mask(_mm512_loadu_si512(day + b + k), vdv);
                __m512i i0 = _mm512_add_epi32(_mm512_set1_epi32((int)k), iota);
                _mm512_storeu_si512(idx + n, _mm512_maskz_compress_epi32((__mmask16)(m & 0xFFFF), i0));
                n += (uint32_t)__builtin_popcount(m & 0xFFFF);
                __m512i i1 = _mm512_add_epi32(i0, _mm512_set1_epi32(16));
                _mm512_storeu_si512(idx + n, _mm512_maskz_compress_epi32((__mmask16)(m >> 16), i1));
                n += (uint32_t)__builtin_popcount(m >> 16);
            }
        }
#endif
        for (; k < len; k++) { idx[n] = k; n += (uint64_t)day[b + k] >= dv; }
    }
    if (R.mode == 0) {  // typed loop: pump and cost widths resolved once per chunk
        const int32_t* sg = R.site_grp - R.sbase;
        const int64_t pb = vpump.base - R.pbase, cb = vcost.base;
        const Acc& ps = R.psite;
        visit_acc(vpump, [&](auto pp) {
            visit_acc(vcost, [&](auto cp) {
                for (uint32_t k = 0; k < n; k++) {
                    uint64_t j = b + idx[k];
                    size_t s = slot(sg[ps.get((uint64_t)(pb + (int64_t)pp[j]))], G, j);
                    nsvc[s]++;
                    cost[s] += (CT)(cb + (int64_t)cp[j]);
                }
            });
        });
        return;
    }
    for (uint32_t k = 0; k < n; k++) {
        uint64_t j = b + idx[k];
        size_t s = slot(R(vpump.get(j)), G, j);
        nsvc[s]++;
        cost[s] += (CT)vcost.get(j);
    }
}

static char* format_u128(unsigned __int128 u, char* o) {
    char tmp[48]; int n = 0;
    do { tmp[n++] = char('0' + (int)(u % 10)); u /= 10; } while (u);
    while (n) *o++ = tmp[--n];
    return o;
}
static char* format_dec128(i128 cents, char* o) {
    unsigned __int128 u = cents < 0 ? (unsigned __int128)0 - (unsigned __int128)cents : (unsigned __int128)cents;
    if (cents < 0) *o++ = '-';
    o = format_u128(u / 100, o);
    unsigned f = (unsigned)(u % 100);
    o[0] = '.'; o[1] = char('0' + f / 10); o[2] = char('0' + f % 10);
    return o + 3;
}

// =============================================================================================
// Thread team (tree spawn, spin barriers)
// =============================================================================================
static int g_T = 1;
static uint64_t g_CH = 65536;  // rows per work chunk
static std::atomic<int> g_ready{0}, g_done{0}, g_merged{0};
static void (*g_body)(int) = nullptr;

static inline void spin_until(const std::atomic<int>& a, int v) {
    unsigned n = 0;
    while (a.load(std::memory_order_acquire) < v) {
        if (++n < 4096) _mm_pause();
        else sched_yield();
    }
}
static void* thread_entry(void* arg);
static const size_t STACK_BYTES = 1 << 18;
static char* g_stacks = nullptr;
static void spawn_children(int tid) {
    pthread_attr_t at;
    pthread_attr_init(&at);
    pthread_attr_setdetachstate(&at, PTHREAD_CREATE_DETACHED);
    int c0 = tid == 0 ? 1 : 2 * tid, c1 = tid == 0 ? 1 : 2 * tid + 1;  // main spawns only 1; t spawns 2t, 2t+1
    for (int c = c0; c <= c1 && c < g_T; c++) {
        pthread_t th;
        // stacks come from one region mapped by main: no mmap/mprotect (mmap_lock writers) per thread
        pthread_attr_setstack(&at, g_stacks + (size_t)c * STACK_BYTES, STACK_BYTES);
        if (pthread_create(&th, &at, thread_entry, (void*)(intptr_t)c) != 0) fail("pthread_create failed");
    }
    pthread_attr_destroy(&at);
}
static void* thread_entry(void* arg) {
    int tid = (int)(intptr_t)arg;
    spawn_children(tid);
    spin_until(g_ready, 1);
    g_body(tid);
    return nullptr;
}

// =============================================================================================
// Query
// =============================================================================================
static bool g_prof = false;
static double g_t0 = 0;
static const char* g_pw[16];
static double g_pt[16];
static int g_pn = 0;
static void prof(const char* what) {
    if (g_prof && g_pn < 16) { g_pt[g_pn] = now_ms() - g_t0; g_pw[g_pn++] = what; }
}
static void prof_dump() {
    for (int i = 0; i < g_pn; i++) fprintf(stderr, "%8.3f ms  %s\n", g_pt[i], g_pw[i]);
}

struct Q {
    std::string dir;
    const Table *S, *P, *R, *V;
    const Column *s_id, *s_name, *s_soil, *p_id, *p_site, *r_pump, *r_power, *r_state, *v_pump, *v_day, *v_cost;
};

template <class CT>
static void run(const Q& q, int T);

static int real_main(int argc, char** argv);
int main(int argc, char** argv) {
    try {
        return real_main(argc, argv);
    } catch (const std::exception& ex) {  // malformed store (missing table/column, bad number in meta.txt, ...)
        fail(ex.what());
    }
}
static int real_main(int argc, char** argv) {
    g_t0 = now_ms();
    if (argc < 3) { fprintf(stderr, "usage: %s <store_dir> <num_threads>\n", argv[0]); return 2; }
    g_prof = getenv("U3_PROF") != nullptr;
    int T = std::max(1, atoi(argv[2]));
    const std::string dir = argv[1];
    static std::vector<Table> tabs = parse_meta(dir);
    prof("meta");
    Q q;
    q.dir = dir;
    q.S = &find_table(tabs, "site"); q.P = &find_table(tabs, "pump");
    q.R = &find_table(tabs, "reading"); q.V = &find_table(tabs, "service");
    q.s_id = &q.S->col("s_id"); q.s_name = &q.S->col("s_name"); q.s_soil = &q.S->col("s_soil");
    q.p_id = &q.P->col("p_id"); q.p_site = &q.P->col("p_site");
    q.r_pump = &q.R->col("r_pump"); q.r_power = &q.R->col("r_power"); q.r_state = &q.R->col("r_state");
    q.v_pump = &q.V->col("v_pump"); q.v_day = &q.V->col("v_day"); q.v_cost = &q.V->col("v_cost");
    for (const Table* t : {q.R, q.V})  // zone-map geometry used to index r_power / v_day zone maps
        if (t->block_rows == 0 || t->nblocks < (t->rows + t->block_rows - 1) / t->block_rows)
            violated("zone-map block geometry inconsistent with row count");

    // ---- adaptive team size (~BPT bytes scanned per thread); the team is spawned now, maps happen meanwhile ----
    {
        auto w = [](const Column* c) { return (uint64_t)std::max(c->width, 1); };
        uint64_t bytes = q.R->rows * (w(q.r_state) + w(q.r_power)) + q.V->rows * (w(q.v_day) + w(q.v_pump) + w(q.v_cost));
        uint64_t BPT = getenv("U3_BPT") ? strtoull(getenv("U3_BPT"), nullptr, 10) : (3ull << 20);
        // the scan is memory-bound: beyond one thread per physical core (SMT siblings) it only adds contention
        long ncpu = sysconf(_SC_NPROCESSORS_ONLN);
        uint64_t cap = getenv("U3_CAP") ? strtoull(getenv("U3_CAP"), nullptr, 10) : (uint64_t)std::max(1L, ncpu / 2);
        g_T = (int)std::min<uint64_t>(std::min<uint64_t>((uint64_t)T, cap), std::max<uint64_t>(1, (bytes + BPT - 1) / BPT));
        if (getenv("U3_CH")) g_CH = strtoull(getenv("U3_CH"), nullptr, 10);
        if (g_T > 1) {
            g_stacks = (char*)mmap(nullptr, STACK_BYTES * g_T, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_STACK, -1, 0);
            if (g_stacks == MAP_FAILED) fail("mmap of thread stacks failed");
            spawn_children(0);
        }
    }
    prof("spawned");
    map_col(dir, *q.s_id, false, false); map_col(dir, *q.s_name, false, false); map_col(dir, *q.s_soil, false, false);
    map_col(dir, *q.p_id, false, false); map_col(dir, *q.p_site, false, false);
    map_col(dir, *q.r_pump, false, false); map_col(dir, *q.r_power, true, false); map_col(dir, *q.r_state, false, false);
    map_col(dir, *q.v_pump, false, false); map_col(dir, *q.v_day, true, false); map_col(dir, *q.v_cost, false, false);
    prof("mapped");
    // int64 per-thread sums are exact if rows * max|cost| < 2^63; otherwise accumulate in int128.
    uint64_t mabs = (uint64_t)std::max(std::llabs(q.v_cost->min), std::llabs(q.v_cost->max));
    bool small = (mabs == 0 || q.V->rows < (uint64_t)INT64_MAX / mabs) && !getenv("U3_I128");  // env: testing only
    if (small) run<int64_t>(q, T); else run<i128>(q, T);
    fflush(stdout);
    prof_dump();
    _exit(0);
}

template <class CT>
static void run(const Q& q, int T) {
    const Table &S = *q.S, &P = *q.P, &R = *q.R, &V = *q.V;
    const Column &s_id = *q.s_id, &s_name = *q.s_name, &s_soil = *q.s_soil, &p_id = *q.p_id, &p_site = *q.p_site;
    const Column &r_pump = *q.r_pump, &r_power = *q.r_power, &r_state = *q.r_state;
    const Column &v_pump = *q.v_pump, &v_day = *q.v_day, &v_cost = *q.v_cost;

    // ---- empty-result shortcuts from exact facts (inner joins: any empty side -> no rows) ----
    if (S.rows == 0 || R.rows == 0 || V.rows == 0 || P.rows == 0) return;
    uint32_t state_v = 0;
    if (r_state.enc == Enc::Char1) {
        state_v = (uint8_t)'R';
    } else if (r_state.enc == Enc::Dict) {
        int64_t c = r_state.find_code("R");
        if (c < 0) return;
        state_v = (uint32_t)c;
    } else violated("r_state is neither char1 nor dict");
    if (!r_power.is_numeric() || !v_day.is_numeric() || !v_cost.is_numeric()) violated("unexpected column kind");
    if (r_power.min > 0 || r_power.max < 0) return;
    const uint64_t power_v = (uint64_t)(0 - r_power.base);
    const int64_t DAY = date("2025-01-01");
    if (v_day.max < DAY) return;
    const uint64_t day_v = (uint64_t)(std::max(DAY, v_day.min) - v_day.base);

    const int TT = g_T;

    // ---- sites: compact group id for s_soil IN ('C','P') ----
    std::vector<int32_t> site_grp(S.rows, -1);
    std::vector<uint32_t> grp_site;  // group -> site row
    if (s_soil.enc == Enc::Char1) {
        const uint8_t* so = (const uint8_t*)s_soil.data;
        for (uint64_t i = 0; i < S.rows; i++)
            if (so[i] == 'C' || so[i] == 'P') { site_grp[i] = (int32_t)grp_site.size(); grp_site.push_back((uint32_t)i); }
    } else {
        for (uint64_t i = 0; i < S.rows; i++) {
            std::string_view so = s_soil.str(i);
            if (so == "C" || so == "P") { site_grp[i] = (int32_t)grp_site.size(); grp_site.push_back((uint32_t)i); }
        }
    }
    const size_t G = grp_site.size();

    // ---- pump key -> group resolver ----
    Resolver res;
    std::vector<int32_t> arr;
    std::unordered_map<int64_t, int32_t> hmap;
    int force = getenv("U3_RESOLVER") ? atoi(getenv("U3_RESOLVER")) : -1;  // testing only
    if (force <= 0 && p_id.dense && s_id.dense && p_id.enc == Enc::Seq && s_id.enc == Enc::Seq) {
        // FK containment by metadata: every r_pump / v_pump in the p_id range, every p_site in the s_id range
        if (r_pump.min < p_id.min || r_pump.max > p_id.max || v_pump.min < p_id.min || v_pump.max > p_id.max)
            violated("pump foreign key outside the p_id range");
        if (p_site.min < s_id.min || p_site.max > s_id.max) violated("p_site outside the s_id range");
        res.mode = 0; res.psite = Acc(p_site); res.pbase = p_id.base; res.sbase = s_id.base; res.site_grp = site_grp.data();
    } else {
        std::unordered_map<int64_t, int32_t> sk;
        bool sdense = s_id.dense && s_id.enc == Enc::Seq;
        if (!sdense) { sk.reserve(S.rows * 2); for (uint64_t i = 0; i < S.rows; i++) sk[s_id.get(i)] = site_grp[i]; }
        auto site_of = [&](int64_t key) -> int32_t {
            if (sdense) {
                uint64_t r = (uint64_t)(key - s_id.base);
                if (r >= S.rows) violated("p_site without matching s_id");
                return site_grp[r];
            }
            auto it = sk.find(key);
            if (it == sk.end()) violated("p_site without matching s_id");
            return it->second;
        };
        uint64_t range = (uint64_t)(p_id.max - p_id.min) + 1;
        if (force != 2 && range <= std::max<uint64_t>(P.rows * 8, 1u << 20) && range <= (1ull << 28)) {
            arr.assign(range, -2);
            for (uint64_t i = 0; i < P.rows; i++) arr[(uint64_t)(p_id.get(i) - p_id.min)] = site_of(p_site.get(i));
            res.mode = 1; res.arr = arr.data(); res.amin = p_id.min; res.alen = range;
        } else {
            hmap.reserve(P.rows * 2);
            for (uint64_t i = 0; i < P.rows; i++) hmap[p_id.get(i)] = site_of(p_site.get(i));
            res.mode = 2; res.h = &hmap;
        }
    }
    Acc rpump(r_pump), vpump(v_pump), vcost(v_cost);

    // ---- per-thread accumulators: lazily zeroed anonymous memory, one page-aligned slab per thread ----
    // slab of thread t: anom[GS] u64 | nsvc[GS] u64 | cost[GS] CT | idx[CH+64] u32   (GS = G + 8 dummy slots)
    const uint64_t CH = g_CH;
    const size_t GS = G + 8;
    const size_t slab = ((GS * (16 + sizeof(CT)) + (CH + 64) * 4 + CH * 9 + 4095) / 4096) * 4096 + 4096;
    char* accmem = G ? (char*)mmap(nullptr, slab * TT, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0) : nullptr;
    if (G && accmem == MAP_FAILED) fail("mmap of accumulators failed");
    auto anom_of = [&](int t) { return (uint64_t*)(accmem + slab * t); };
    auto nsvc_of = [&](int t) { return (uint64_t*)(accmem + slab * t) + GS; };
    auto cost_of = [&](int t) { return (CT*)((uint64_t*)(accmem + slab * t) + 2 * GS); };
    auto idx_of = [&](int t) { return (uint32_t*)(cost_of(t) + GS); };
    auto bufs_of = [&](int t) { return (uint8_t*)(idx_of(t) + CH + 64); };
    auto bufp_of = [&](int t) { return (void*)(bufs_of(t) + CH); };
    std::vector<uint64_t> anom(G), nsvc(G);
    std::vector<i128> cost(G);

    // ---- work: chunks of service, then of reading ----
    const uint64_t NV = (V.rows + CH - 1) / CH, NR = (R.rows + CH - 1) / CH;
    std::atomic<uint64_t> next{0};
    const uint8_t* st8 = (r_state.enc == Enc::Char1 || r_state.width == 1) ? (const uint8_t*)r_state.data : nullptr;
    // Large reading tables (beyond the L3 cache) are scanned by pread into per-thread buffers instead of mmap:
    // that avoids mapping ~45K pages per 100 MB, which costs more than the copy once data comes from DRAM.
    const uint64_t PREAD_MIN = getenv("U3_PREAD") ? strtoull(getenv("U3_PREAD"), nullptr, 10) : (64ull << 20);
    const bool use_pread = st8 && r_power.enc == Enc::For && r_power.width <= 4 &&
                           R.rows * (uint64_t)(1 + r_power.width) >= PREAD_MIN;
    int fd_state = -1, fd_power = -1;
    if (use_pread) {
        fd_state = ::open((q.dir + "/reading/" + r_state.name + ".data").c_str(), O_RDONLY);
        fd_power = ::open((q.dir + "/reading/" + r_power.name + ".data").c_str(), O_RDONLY);
        if (fd_state < 0 || fd_power < 0) fail("cannot open reading column files");
    }

    auto body = [&](int tid) {
        if (G) {
            uint64_t* an = anom_of(tid);
            uint64_t* ns = nsvc_of(tid);
            CT* co = cost_of(tid);
            uint32_t* ix = idx_of(tid);
            uint8_t* bufs = bufs_of(tid);
            void* bufp = bufp_of(tid);
            uint64_t k;
            while ((k = next.fetch_add(1, std::memory_order_relaxed)) < NV + NR) {
                if (k < NV) {
                    uint64_t b = k * CH, e = std::min(V.rows, b + CH);
                    bool any = false, all = true;
                    for (uint64_t blk = b / V.block_rows; blk <= (e - 1) / V.block_rows; blk++) {
                        if (v_day.zmax(blk) >= DAY) any = true;
                        if (v_day.zmin(blk) < DAY) all = false;
                    }
                    if (!any) continue;
                    v_day.visit([&](auto dy) { scan_service<CT>(dy, b, e, day_v, all, vpump, vcost, res, ns, co, G, ix); });
                } else {
                    uint64_t b = (k - NV) * CH, e = std::min(R.rows, b + CH);
                    bool any = false;
                    for (uint64_t blk = b / R.block_rows; blk <= (e - 1) / R.block_rows; blk++)
                        if (r_power.zmin(blk) <= 0 && r_power.zmax(blk) >= 0) any = true;
                    if (!any) continue;
                    r_power.visit([&](auto pw) {
                        using PA = decltype(pw);
#if defined(__AVX512BW__)
                        if constexpr (std::is_pointer_v<PA>) {
                            using PT = std::remove_const_t<std::remove_pointer_t<PA>>;
                            if constexpr (sizeof(PT) <= 4) {
                                if (st8) {
                                    if (use_pread) {  // copy the chunk into L2-resident buffers: no page faults
                                        pread_full(fd_state, bufs, e - b, b);
                                        pread_full(fd_power, bufp, (e - b) * sizeof(PT), b * sizeof(PT));
                                        scan_reading_avx<PT>(bufs, (const PT*)bufp, e - b, b, state_v, power_v, rpump, res, an, G);
                                    } else {
                                        scan_reading_avx<PT>(st8 + b, pw + b, e - b, b, state_v, power_v, rpump, res, an, G);
                                    }
                                    return;
                                }
                            }
                        }
#endif
                        if (st8) scan_reading(st8, pw, b, e, state_v, power_v, rpump, res, an, G);
                        else scan_reading((const uint16_t*)r_state.data, pw, b, e, state_v, power_v, rpump, res, an, G);
                    });
                }
            }
        }
        g_done.fetch_add(1, std::memory_order_acq_rel);
        spin_until(g_done, g_T);
        // merge my slice of groups across all threads
        size_t g0 = G * (size_t)tid / g_T, g1 = G * (size_t)(tid + 1) / g_T;
        for (int t = 0; t < g_T; t++) {
            const uint64_t* a = anom_of(t);
            const uint64_t* n = nsvc_of(t);
            const CT* c = cost_of(t);
            for (size_t g = g0; g < g1; g++) { anom[g] += a[g]; nsvc[g] += n[g]; cost[g] += (i128)c[g]; }
        }
        g_merged.fetch_add(1, std::memory_order_acq_rel);
    };
    static std::function<void(int)> sbody;
    sbody = body;
    g_body = [](int tid) { sbody(tid); };
    g_ready.store(1, std::memory_order_release);
    prof("prepared");
    body(0);
    spin_until(g_merged, g_T);
    prof("merged");

    // ---- inner joins + ORDER BY n_anom DESC, cost DESC, s_id LIMIT 25 ----
    std::vector<uint32_t> cand;
    for (size_t g = 0; g < G; g++) if (anom[g] && nsvc[g]) cand.push_back((uint32_t)g);
    auto less = [&](uint32_t x, uint32_t y) {
        if (anom[x] != anom[y]) return anom[x] > anom[y];
        if (cost[x] != cost[y]) return cost[x] > cost[y];
        return s_id.get(grp_site[x]) < s_id.get(grp_site[y]);
    };
    size_t K = std::min<size_t>(25, cand.size());
    std::partial_sort(cand.begin(), cand.begin() + K, cand.end(), less);

    std::string out;
    char buf[160];
    for (size_t k = 0; k < K; k++) {
        uint32_t g = cand[k], row = grp_site[g];
        char* o = format_int(s_id.get(row), buf);
        *o++ = '|';
        out.append(buf, o - buf);
        out.append(s_name.str(row));
        o = buf;
        *o++ = '|';
        o = format_int((int64_t)nsvc[g], o); *o++ = '|';
        o = format_dec128(cost[g], o); *o++ = '|';
        o = format_int((int64_t)anom[g], o); *o++ = '\n';
        out.append(buf, o - buf);
    }
    fwrite(out.data(), 1, out.size(), stdout);
    prof("printed");
}
