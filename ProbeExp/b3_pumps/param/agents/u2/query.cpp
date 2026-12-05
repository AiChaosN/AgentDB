// U2: top 20 pumps (model prefix, installed before a day, with an expensive service of one kind)
// by number of readings above a pressure threshold.          (stage: optimize)
//
// Plan (fast path: r_pump key range < 2^26, keys addressed by idx = key - r_pump.min)
//   phase 1 (parallel items): pump chunks  -> candrow[idx] = row+1 for model-prefix && installed-before pumps
//                             service chunks -> servk[idx] = 1 for kind = $4 && cost > $5
//           last finisher: bitmap bm = candrow!=0 && servk  (the pumps that can form a group), Q = popcount;
//           compact slots (Q small) or key-indexed counters (Q large).
//   phase 2 (parallel items, zone-map pruned): reading rows with r_pressure > $3 whose pump bit is set
//           -> per-thread counter++ (AVX-512: 16 rows/compare, bitmap gather, sparse bit loop for matches)
//   phase 3 (parallel when large): sum per-thread counters, local top-20, final top-20.
// Phases are separated by item-completion counters (not thread barriers), so late-started threads never
// delay progress; threads are detached and the process ends with _exit.
// General path (key range >= 2^26): hash-table version (run_general).
#include "/path/to/AgentDB/ProbeExp/b3_pumps/published/store.h"

#include <cctype>
#include <cinttypes>
#include <immintrin.h>
#include <pthread.h>
#include <sched.h>

using namespace agentdb;
#ifdef QTIME
#include <time.h>
static double qt0;
static double qnow() { timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec * 1e3 + t.tv_nsec / 1e6; }
#define QT(label) fprintf(stderr, "T %-10s %.3f\n", label, qnow() - qt0)
#else
#define QT(label)
#endif

[[noreturn]] static void die(const char* m) {
    fprintf(stderr, "error: %s\n", m);
    _exit(2);
}

// ------------------------------------------------------------------------------------------------
// Light store open: parse meta.txt, map only the files of the 8 columns this query touches.
// ------------------------------------------------------------------------------------------------
struct LTable {
    const char* name;
    bool found = false;
    uint64_t rows = 0, block_rows = 65536, nblocks = 0;
    std::vector<Column> cols;
    uint64_t block_begin(uint64_t b) const { return b * block_rows; }
    uint64_t block_end(uint64_t b) const { return std::min(rows, (b + 1) * block_rows); }
};

// Map `n` bytes of a store file (n is known from meta.txt: rows*width, nblocks*16, (dict_size+1)*4, ...).
static const void* map_file(const std::string& path, uint64_t n) {
    if (n == 0) return nullptr;
    int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) die(("cannot open " + path).c_str());
    void* p = mmap(nullptr, n, PROT_READ, MAP_SHARED, fd, 0);
    ::close(fd);
    if (p == MAP_FAILED) die(("mmap failed: " + path).c_str());
    return p;
}

static void load_store(const std::string& dir, LTable* tabs, int ntabs, const char* const* const* want) {
    std::string mp = dir + "/meta.txt";
    int fd = ::open(mp.c_str(), O_RDONLY);
    if (fd < 0) die("cannot open meta.txt");
    std::string buf;
    {
        char tmp[65536];
        ssize_t k;
        while ((k = ::read(fd, tmp, sizeof tmp)) > 0) buf.append(tmp, (size_t)k);
        ::close(fd);
    }
    int cur = -1;  // index into tabs of the current table, -1 = not wanted
    size_t pos = 0;
    std::vector<std::pair<std::string_view, std::string_view>> kv;
    while (pos < buf.size()) {
        size_t eol = buf.find('\n', pos);
        if (eol == std::string::npos) eol = buf.size();
        std::string_view line(buf.data() + pos, eol - pos);
        pos = eol + 1;
        if (line.empty() || line[0] == '#') continue;
        // tokens
        kv.clear();
        std::string_view what;
        size_t i = 0;
        bool first = true;
        while (i < line.size()) {
            while (i < line.size() && (line[i] == ' ' || line[i] == '\t' || line[i] == '\r')) i++;
            size_t j = i;
            while (j < line.size() && line[j] != ' ' && line[j] != '\t' && line[j] != '\r') j++;
            if (j > i) {
                std::string_view tok = line.substr(i, j - i);
                if (first) { what = tok; first = false; }
                else {
                    size_t e = tok.find('=');
                    if (e != std::string_view::npos) kv.emplace_back(tok.substr(0, e), tok.substr(e + 1));
                }
            }
            i = j;
        }
        auto get = [&](std::string_view k) -> std::string_view {
            for (auto& p : kv) if (p.first == k) return p.second;
            return std::string_view();
        };
        auto I = [&](std::string_view k, int64_t def) -> int64_t {
            std::string_view v = get(k);
            if (v.empty()) return def;
            return strtoll(std::string(v).c_str(), nullptr, 10);
        };
        if (what == "table") {
            cur = -1;
            std::string_view nm = get("name");
            for (int t = 0; t < ntabs; t++)
                if (nm == tabs[t].name) {
                    cur = t;
                    LTable& T = tabs[t];
                    T.found = true;
                    T.rows = (uint64_t)I("rows", 0);
                    T.block_rows = (uint64_t)I("block_rows", 65536);
                    T.nblocks = (uint64_t)I("nblocks", 0);
                }
        } else if (what == "col" && cur >= 0) {
            std::string_view nm = get("name");
            bool wanted = false;
            for (const char* const* w = want[cur]; *w; w++) if (nm == *w) wanted = true;
            if (!wanted) continue;
            LTable& T = tabs[cur];
            Column c;
            c.table = T.name; c.name = std::string(nm); c.type = std::string(get("type"));
            c.rows = T.rows; c.nblocks = T.nblocks; c.block_rows = T.block_rows;
            std::string_view k = get("kind"), e = get("enc");
            c.kind = k == "int" ? Kind::Int : k == "decimal" ? Kind::Decimal : k == "date" ? Kind::Date
                   : k == "string" ? Kind::String : Kind::Char1;
            c.enc = e == "seq" ? Enc::Seq : e == "for" ? Enc::For : e == "dict" ? Enc::Dict
                  : e == "plain" ? Enc::Plain : Enc::Char1;
            c.width = (int)I("width", 0);
            c.base = I("base", 0); c.min = I("min", 0); c.max = I("max", 0); c.ndv = I("ndv", -1);
            c.sorted = I("sorted", 0); c.strict = I("strict", 0); c.unique = I("unique", 0); c.dense = I("dense", 0);
            c.min_len = (uint32_t)I("min_len", 0); c.max_len = (uint32_t)I("max_len", 0); c.ascii = I("ascii", 0);
            c.off_width = (int)I("off_width", 0); c.dict_size = (uint32_t)I("dict_size", 0);
            std::string pre = dir + "/" + T.name + "/" + c.name;
            const uint64_t R = T.rows;
            if (c.enc == Enc::For || c.enc == Enc::Dict || c.enc == Enc::Char1)
                c.data = map_file(pre + ".data", R * (uint64_t)c.width);
            if (c.is_numeric() && c.name == "r_pressure")  // the only zone map this query uses
                c.zmap = (const int64_t*)map_file(pre + ".zmap", T.nblocks * 16);
            if (c.enc == Enc::Plain) {
                c.off = map_file(pre + ".off", R ? (R + 1) * (uint64_t)c.off_width : 0);
                uint64_t nbytes = !R ? 0 : c.off_width == 4 ? ((const uint32_t*)c.off)[R] : ((const uint64_t*)c.off)[R];
                c.bytes = (const char*)map_file(pre + ".str", nbytes);
            }
            if (c.enc == Enc::Dict) {
                c.dict_off = (const uint32_t*)map_file(pre + ".dictoff", R ? ((uint64_t)c.dict_size + 1) * 4 : 0);
                c.dict_bytes = (const char*)map_file(pre + ".dictstr", c.dict_off ? c.dict_off[c.dict_size] : 0);
            }
            T.cols.push_back(std::move(c));
        }
    }
}

static const Column& colof(const LTable& t, const char* n) {
    for (auto& c : t.cols) if (c.name == n) return c;
    die((std::string("missing column ") + n).c_str());
}

// ------------------------------------------------------------------------------------------------
// Parameters
// ------------------------------------------------------------------------------------------------
// DECIMAL literal -> cents (round half away from zero beyond 2 fractional digits, like a DuckDB cast).
static bool parse_decimal(const char* s, int64_t& out) {
    while (*s == ' ' || *s == '\t') s++;
    bool neg = false;
    if (*s == '+' || *s == '-') { neg = *s == '-'; s++; }
    __int128 ip = 0;
    int nd = 0;
    while (isdigit((unsigned char)*s)) {
        if (ip < (__int128)1000000000000000000LL) ip = ip * 10 + (*s - '0');
        else return false;
        s++; nd++;
    }
    int64_t frac = 0;
    int nf = 0;
    bool up = false;
    if (*s == '.') {
        s++;
        while (isdigit((unsigned char)*s)) {
            if (nf < 2) frac = frac * 10 + (*s - '0');
            else if (nf == 2) up = *s >= '5';
            nf++; nd++; s++;
        }
    }
    while (*s == ' ' || *s == '\t') s++;
    if (*s || nd == 0) return false;
    for (int k = nf; k < 2; k++) frac *= 10;
    __int128 v = ip * 100 + frac + (up ? 1 : 0);
    if (v > (__int128)4000000000000000000LL) return false;
    out = neg ? -(int64_t)v : (int64_t)v;
    return true;
}

// DATE literal YYYY-MM-DD -> days since epoch
static bool parse_date(const char* s, int64_t& out) {
    while (*s == ' ') s++;
    int64_t y = 0, m = 0, d = 0;
    int ny = 0, nm = 0, ndd = 0;
    while (isdigit((unsigned char)*s)) { y = y * 10 + (*s++ - '0'); if (++ny > 6) return false; }
    if (*s++ != '-') return false;
    while (isdigit((unsigned char)*s)) { m = m * 10 + (*s++ - '0'); if (++nm > 2) return false; }
    if (*s++ != '-') return false;
    while (isdigit((unsigned char)*s)) { d = d * 10 + (*s++ - '0'); if (++ndd > 2) return false; }
    while (*s == ' ') s++;
    if (*s || !ny || !nm || !ndd || m < 1 || m > 12 || d < 1) return false;
    static const int mdays[] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    bool leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    int lim = mdays[m - 1] + (m == 2 && leap ? 1 : 0);
    if (d > lim) return false;
    out = days_from_civil(y, (unsigned)m, (unsigned)d);
    return true;
}

// ------------------------------------------------------------------------------------------------
// Top-K
// ------------------------------------------------------------------------------------------------
struct Top {
    uint64_t cnt;
    int64_t key;
    uint64_t ref;  // fast path: key index; general path: slot
};
static inline bool better(const Top& a, const Top& b) {  // a ranks before b
    return a.cnt != b.cnt ? a.cnt > b.cnt : a.key < b.key;
}
static void push_top(std::vector<Top>& t, const Top& x, size_t K) {
    if (t.size() == K && !better(x, t.back())) return;
    auto it = std::upper_bound(t.begin(), t.end(), x, [](const Top& a, const Top& b) { return better(a, b); });
    t.insert(it, x);
    if (t.size() > K) t.pop_back();
}
static const size_t K = 20;

// ------------------------------------------------------------------------------------------------
// Common query state
// ------------------------------------------------------------------------------------------------
static const Column *p_id, *p_model, *p_inst, *r_pump, *r_pr, *v_pump, *v_kind, *v_cost;
static LTable TP{"pump", false, 0, 65536, 0, {}}, TR{"reading", false, 0, 65536, 0, {}}, TV{"service", false, 0, 65536, 0, {}};
static std::string g_prefix, g_kind;
static int64_t g_pthr, g_cthr, g_inst_before;
static bool model_dict, kind_dict;
static int64_t kind_code = -1;
static std::vector<uint8_t> model_ok;
static bool inst_all;
static uint64_t inst_lim, cost_lo, pr_lo;
static int64_t dmin, dmax;
static uint64_t range_;
static std::string out;

[[noreturn]] static void finish() {
    if (!out.empty()) { ssize_t r = write(1, out.data(), out.size()); (void)r; }
    _exit(0);
}
static void emit(const std::vector<Top>& top, const std::vector<uint64_t>& rows) {
    char buf[64];
    for (size_t i = 0; i < top.size(); i++) {
        char* e = format_int(top[i].key, buf);
        out.append(buf, e);
        out.push_back('|');
        out.append(p_model->str(rows[i]));
        out.push_back('|');
        e = format_int((int64_t)top[i].cnt, buf);
        out.append(buf, e);
        out.push_back('\n');
    }
}
static inline bool model_pass_str(std::string_view e) {
    return e.size() >= g_prefix.size() && memcmp(e.data(), g_prefix.data(), g_prefix.size()) == 0;
}

// ------------------------------------------------------------------------------------------------
// General path (r_pump key range >= 2^26): open-addressing hash key -> slot.
// ------------------------------------------------------------------------------------------------
struct KeyHash {
    std::vector<int64_t> keys;
    std::vector<uint32_t> vals;  // 0 = empty
    uint64_t mask = 0;
    int shift = 64;
    void init(size_t n) {
        size_t cap = 16;
        while (cap < 2 * n + 16) cap <<= 1;
        keys.assign(cap, 0); vals.assign(cap, 0); mask = cap - 1;
        shift = 64 - __builtin_ctzll(cap);
    }
    inline uint64_t h(int64_t k) const { return ((uint64_t)k * 0x9E3779B97F4A7C15ull) >> shift; }
    void put(int64_t k, uint32_t v) {
        uint64_t i = h(k);
        while (vals[i] && keys[i] != k) i = (i + 1) & mask;
        keys[i] = k; vals[i] = v;
    }
    inline uint32_t get(int64_t k) const {
        uint64_t i = h(k);
        while (vals[i]) { if (keys[i] == k) return vals[i]; i = (i + 1) & mask; }
        return 0;
    }
};

[[noreturn]] static void run_general(int T) {
    std::vector<uint64_t> slot_row{0};
    std::vector<int64_t> slot_key{0};
    p_inst->visit([&](auto ins) {
        for (uint64_t i = 0; i < TP.rows; i++) {
            if (!(inst_all || (uint64_t)ins[i] < inst_lim)) continue;
            bool ok = model_dict ? (bool)model_ok[p_model->code(i)] : model_pass_str(p_model->str(i));
            if (!ok) continue;
            int64_t k = p_id->get(i);
            if (k < dmin || k > dmax) continue;
            slot_row.push_back(i);
            slot_key.push_back(k);
        }
    });
    const uint32_t Q = (uint32_t)slot_row.size() - 1;
    if (Q == 0) finish();
    KeyHash kh;
    kh.init(Q);
    for (uint32_t s = 1; s <= Q; s++) kh.put(slot_key[s], s);
    std::vector<uint8_t> served(Q + 1, 0);
    v_pump->visit([&](auto vp) { v_cost->visit([&](auto vc) {
        for (uint64_t i = 0; i < TV.rows; i++) {
            if ((uint64_t)vc[i] < cost_lo) continue;
            bool ok = kind_dict ? (int64_t)v_kind->code(i) == kind_code : v_kind->str(i) == g_kind;
            if (ok) served[kh.get(v_pump->base + (int64_t)vp[i])] = 1;
        }
    }); });
    served[0] = 0;
    std::vector<uint64_t*> tcnt(T, nullptr);
    std::vector<std::pair<uint64_t, uint64_t>> items;
    for (uint64_t b = 0; b < TR.nblocks; b++)
        if (r_pr->zmax(b) > g_pthr) items.push_back({TR.block_begin(b), TR.block_end(b)});
    parallel_for(items.size(), T, [&](size_t it, int tid) {
        uint64_t*& c = tcnt[tid];
        if (!c) c = (uint64_t*)calloc(Q + 1, sizeof(uint64_t));
        r_pump->visit([&](auto rp) { r_pr->visit([&](auto pr) {
            for (uint64_t i = items[it].first; i < items[it].second; i++)
                if ((uint64_t)pr[i] >= pr_lo) c[kh.get(r_pump->base + (int64_t)rp[i])]++;
        }); });
    });
    std::vector<Top> top;
    for (uint32_t s = 1; s <= Q; s++) {
        if (!served[s]) continue;
        uint64_t tot = 0;
        for (auto p : tcnt) if (p) tot += p[s];
        if (tot) push_top(top, Top{tot, slot_key[s], s}, K);
    }
    std::vector<uint64_t> rows;
    for (auto& t : top) rows.push_back(slot_row[t.ref]);
    emit(top, rows);
    finish();
}

// ------------------------------------------------------------------------------------------------
// Fast path state
// ------------------------------------------------------------------------------------------------
#if defined(__AVX512F__) && defined(__AVX512BW__)
#define HAVE_AVX512 1
template <class T> static inline __m512i load16(const T* p);
template <> inline __m512i load16(const uint8_t* p) { return _mm512_cvtepu8_epi32(_mm_loadu_si128((const __m128i*)p)); }
template <> inline __m512i load16(const uint16_t* p) { return _mm512_cvtepu16_epi32(_mm256_loadu_si256((const __m256i*)p)); }
template <> inline __m512i load16(const uint32_t* p) { return _mm512_loadu_si512(p); }
template <class T> struct Vec16Ok { static constexpr bool value = false; };
template <> struct Vec16Ok<const uint8_t*> { static constexpr bool value = true; };
template <> struct Vec16Ok<const uint16_t*> { static constexpr bool value = true; };
template <> struct Vec16Ok<const uint32_t*> { static constexpr bool value = true; };
#else
template <class T> struct Vec16Ok { static constexpr bool value = false; };
#endif

static const uint64_t PCH = 4096, VCH = 16384, RCH = 32768, MCH = 512;
static int T_eff = 1;
static uint32_t* candrow;       // [range] pump row + 1 of a candidate pump (0 = not a candidate)
static uint8_t* servk;          // [range] 1 = has a qualifying service
static uint64_t* bm;            // [range/64+1] candidate && served
static uint32_t* rnk;           // compact mode: [words] number of set bm bits before word w
// compact slot of key index x (1..Q): bitmap rank, no per-key array to fault in
static inline uint32_t slot_of(uint64_t x) {
    const uint64_t w = x >> 6;
    return rnk[w] + (uint32_t)__builtin_popcountll(bm[w] & ((2ull << (x & 63)) - 1));
}
static std::vector<uint32_t> slot_idx;  // compact mode: slot -> idx
static bool keyed;              // counters indexed by idx (else by slot)
static uint64_t Q = 0, E = 0;   // groups possible; counter array length
static uint32_t** tcnt;         // per thread counters
// One anonymous mapping made before any thread starts holds every work array and the thread stacks, so the
// parallel phases never call mmap (which would contend with page faults on the mm lock).
static char* arena;
static uint64_t cnt_stride;     // u32 entries per thread counter array (page multiple)
static const uint64_t STACK = 256 * 1024;
static inline uint64_t pgup(uint64_t x) { return (x + 4095) & ~(uint64_t)4095; }
static uint32_t* cnt_base;
static bool simd_read, simd_svc;
static int64_t v_off;           // idx = v_pump stored - v_off
static uint64_t r_off;          // idx = r_pump stored - r_off (always in [0, range))

static uint32_t n1, n1p, n2, n3;
static std::vector<std::pair<uint64_t, uint64_t>> items2;
static std::vector<std::vector<Top>> part_top;
static std::vector<uint32_t*> arrs;
static std::vector<Top> final_top;

alignas(64) static std::atomic<uint32_t> next1{0};
alignas(64) static std::atomic<uint32_t> done1{0};
alignas(64) static std::atomic<uint32_t> next2{0};
alignas(64) static std::atomic<uint32_t> done2{0};
alignas(64) static std::atomic<uint32_t> next3{0};
alignas(64) static std::atomic<uint32_t> done3{0};
alignas(64) static std::atomic<int> phase{1};  // 1,2,3 = phase may run; 9 = result ready
static const int DONE = 9;

static const uint32_t BUFN = 2048;
static uint32_t* model_ok32;    // [dict_size] 0/1 (gather table)

// ---- phase 1 items ----
static inline void add_cand(uint64_t i) {
    int64_t k = p_id->get(i);
    uint64_t idx = (uint64_t)(k - dmin);
    if (k >= dmin && idx < range_) candrow[idx] = (uint32_t)(i + 1);
}
template <class IP, class MP>
static void pump_kernel(IP ins, MP mc, uint64_t b, uint64_t e) {
#ifdef HAVE_AVX512
    if constexpr (Vec16Ok<IP>::value && Vec16Ok<MP>::value) {
        alignas(64) uint32_t buf[BUFN + 16];
        uint32_t nb = 0;
        const __m512i vlim = _mm512_set1_epi32((int)(uint32_t)(inst_all ? 0 : inst_lim));
        const __m512i iota = _mm512_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15);
        const int* tab = (const int*)model_ok32;
        for (; b + 16 <= e; b += 16) {
            __m512i ok = _mm512_i32gather_epi32(load16(mc + b), tab, 4);
            __mmask16 m = _mm512_test_epi32_mask(ok, ok);
            if (!inst_all) m = _mm512_mask_cmplt_epu32_mask(m, load16(ins + b), vlim);
            __m512i rows = _mm512_add_epi32(iota, _mm512_set1_epi32((int)(uint32_t)b));
            _mm512_storeu_si512(buf + nb, _mm512_maskz_compress_epi32(m, rows));
            nb += (uint32_t)__builtin_popcount(m);
            if (nb >= BUFN) { for (uint32_t j = 0; j < nb; j++) add_cand(buf[j]); nb = 0; }
        }
        for (uint32_t j = 0; j < nb; j++) add_cand(buf[j]);
    }
#endif
    for (uint64_t i = b; i < e; i++)
        if (model_ok[mc[i]] && (inst_all || (uint64_t)ins[i] < inst_lim)) add_cand(i);
}
static void pump_item(uint64_t b, uint64_t e) {
    p_inst->visit([&](auto ins) {
        if (model_dict) {
            p_model->visit_codes([&](auto mc) { pump_kernel(ins, mc, b, e); });
        } else {
            for (uint64_t i = b; i < e; i++)
                if ((inst_all || (uint64_t)ins[i] < inst_lim) && model_pass_str(p_model->str(i))) add_cand(i);
        }
    });
}

static inline void mark_served(int64_t stored) {
    int64_t idx = stored - v_off;
    if (idx >= 0 && (uint64_t)idx < range_) __atomic_store_n(&servk[idx], (uint8_t)1, __ATOMIC_RELAXED);
}
template <class KP, class CP, class VP>
static void svc_kernel(KP kc, CP vc, VP vp, uint64_t b, uint64_t e) {
#ifdef HAVE_AVX512
    if constexpr (Vec16Ok<KP>::value && Vec16Ok<CP>::value && Vec16Ok<VP>::value) {
        if (simd_svc) {
            const __m512i vkc = _mm512_set1_epi32((int)kind_code), vlo = _mm512_set1_epi32((int)(uint32_t)cost_lo);
            const __m512i voff = _mm512_set1_epi32((int)(uint32_t)v_off), vr = _mm512_set1_epi32((int)(uint32_t)range_);
            alignas(64) uint32_t buf[BUFN + 16];
            uint32_t nb = 0;
            uint8_t* sk = servk;
            for (; b + 16 <= e; b += 16) {
                __mmask16 m = _mm512_cmpeq_epi32_mask(load16(kc + b), vkc);
                m = _mm512_mask_cmpge_epu32_mask(m, load16(vc + b), vlo);
                __m512i idx = _mm512_sub_epi32(load16(vp + b), voff);
                m = _mm512_mask_cmplt_epu32_mask(m, idx, vr);
                _mm512_storeu_si512(buf + nb, _mm512_maskz_compress_epi32(m, idx));
                nb += (uint32_t)__builtin_popcount(m);
                if (nb >= BUFN) {
                    for (uint32_t j = 0; j < nb; j++) __atomic_store_n(&sk[buf[j]], (uint8_t)1, __ATOMIC_RELAXED);
                    nb = 0;
                }
            }
            for (uint32_t j = 0; j < nb; j++) __atomic_store_n(&sk[buf[j]], (uint8_t)1, __ATOMIC_RELAXED);
        }
    }
#endif
    for (uint64_t i = b; i < e; i++)
        if ((uint64_t)kc[i] == (uint64_t)kind_code && (uint64_t)vc[i] >= cost_lo) mark_served((int64_t)vp[i]);
}
static void svc_item(uint64_t b, uint64_t e) {
    v_pump->visit([&](auto vp) { v_cost->visit([&](auto vc) {
        if (kind_dict) {
            v_kind->visit_codes([&](auto kc) { svc_kernel(kc, vc, vp, b, e); });
        } else {
            for (uint64_t i = b; i < e; i++)
                if ((uint64_t)vc[i] >= cost_lo && v_kind->str(i) == g_kind) mark_served((int64_t)vp[i]);
        }
    }); });
}

// ---- phase 1 finisher: bitmap, Q, slot mode, counters ----
static void finish1() {
    QT("f1start");
    const uint64_t nw = range_ / 64 + 1;
    (void)0;  // bm is in the arena (zeroed)
    uint64_t q = 0;
    uint64_t w = 0;
#ifdef HAVE_AVX512
    const __m512i z = _mm512_setzero_si512();
    for (; (w + 1) * 64 <= range_; w++) {
        const uint64_t i = w * 64;
        uint64_t s = _mm512_cmpneq_epi8_mask(_mm512_loadu_si512(servk + i), z);
        if (!s) continue;
        uint64_t c = (uint64_t)_mm512_test_epi32_mask(_mm512_loadu_si512(candrow + i), _mm512_loadu_si512(candrow + i))
                   | (uint64_t)_mm512_test_epi32_mask(_mm512_loadu_si512(candrow + i + 16), _mm512_loadu_si512(candrow + i + 16)) << 16
                   | (uint64_t)_mm512_test_epi32_mask(_mm512_loadu_si512(candrow + i + 32), _mm512_loadu_si512(candrow + i + 32)) << 32
                   | (uint64_t)_mm512_test_epi32_mask(_mm512_loadu_si512(candrow + i + 48), _mm512_loadu_si512(candrow + i + 48)) << 48;
        bm[w] = s & c;
        q += (uint64_t)__builtin_popcountll(s & c);
    }
#endif
    for (uint64_t i = w * 64; i < range_; i++)
        if (servk[i] && candrow[i]) { bm[i >> 6] |= 1ull << (i & 63); q++; }
    Q = q;
    QT("f1bitmap");
    if (Q == 0) { phase.store(DONE, std::memory_order_release); return; }
    keyed = Q * 4 > range_ && range_ <= (1u << 22);
#ifdef FORCE
    if (FORCE & 8) keyed = true;
    if (FORCE & 16) keyed = false;
#endif
    if (keyed) {
        E = range_;
    } else {
        E = Q + 1;
        slot_idx.resize(Q + 1);
        uint32_t r = 0;
        for (uint64_t ww = 0; ww < nw; ww++) {
            rnk[ww] = r;
            uint64_t m = bm[ww];
            while (m) {
                slot_idx[++r] = (uint32_t)(ww * 64 + (uint64_t)__builtin_ctzll(m));
                m &= m - 1;
            }
        }
    }
    QT("phase1");
    phase.store(2, std::memory_order_release);
}

// ---- phase 2: reading scan ----
template <bool KEYED>
static inline void flush_counts(uint32_t* buf, uint32_t nb0, uint32_t* __restrict cnt) {
    if (KEYED) { for (uint32_t j = 0; j < nb0; j++) cnt[buf[j]]++; return; }
    const uint64_t* bmp = bm;
    uint32_t nb = 0;
    for (uint32_t j = 0; j < nb0; j++) {
        uint32_t x = buf[j];
        buf[nb] = x;
        nb += (uint32_t)(bmp[x >> 6] >> (x & 63)) & 1u;
    }
    if (KEYED) { for (uint32_t j = 0; j < nb; j++) cnt[buf[j]]++; }
    else { for (uint32_t j = 0; j < nb; j++) cnt[slot_of(buf[j])]++; }
}
template <bool KEYED, class PP, class QP>
static void scan_rows(PP rp, QP pr, uint64_t b, uint64_t e, uint32_t* __restrict cnt) {
    const uint64_t plo = pr_lo, roff = r_off;
    const uint64_t* bmp = bm;
#ifdef HAVE_AVX512
    if constexpr (Vec16Ok<PP>::value && Vec16Ok<QP>::value) {
        if (simd_read) {
            const __m512i vplo = _mm512_set1_epi32((int)(uint32_t)plo), vroff = _mm512_set1_epi32((int)(uint32_t)roff);
            alignas(64) uint32_t buf[BUFN + 16];
            uint32_t nb = 0;
            for (; b + 16 <= e; b += 16) {
                __mmask16 m1 = _mm512_cmpge_epu32_mask(load16(pr + b), vplo);
                __m512i idx = _mm512_sub_epi32(load16(rp + b), vroff);
                _mm512_storeu_si512(buf + nb, _mm512_maskz_compress_epi32(m1, idx));
                nb += (uint32_t)__builtin_popcount(m1);
                if (nb >= BUFN) { flush_counts<KEYED>(buf, nb, cnt); nb = 0; }
            }
            flush_counts<KEYED>(buf, nb, cnt);
        }
    }
#endif
    for (uint64_t i = b; i < e; i++) {
        if ((uint64_t)pr[i] >= plo) {
            uint64_t x = (uint64_t)rp[i] - roff;
            if (KEYED) cnt[x]++;
            else if (bmp[x >> 6] >> (x & 63) & 1) cnt[slot_of(x)]++;
        }
    }
}

static void read_item(uint32_t it, int tid) {
    uint32_t*& c = tcnt[tid];
    if (!c) c = cnt_base + (uint64_t)tid * cnt_stride;
    const uint64_t b = items2[it].first, e = items2[it].second;
    r_pump->visit([&](auto rp) { r_pr->visit([&](auto pr) {
        if (keyed) scan_rows<true>(rp, pr, b, e, c); else scan_rows<false>(rp, pr, b, e, c);
    }); });
}

// ---- phase 3: merge ----
static void merge_range(uint64_t lo, uint64_t hi, std::vector<Top>& tp) {
    const size_t A = arrs.size();
    for (uint64_t x = lo; x < hi; x++) {
        uint64_t tot = 0;
        for (size_t a = 0; a < A; a++) tot += arrs[a][x];
        if (!tot) continue;
        if (keyed && !(bm[x >> 6] >> (x & 63) & 1)) continue;  // keyed counters include non-groups
        uint64_t idx = keyed ? x : slot_idx[x];
        Top t{tot, dmin + (int64_t)idx, idx};
        if (tp.size() == K && !better(t, tp.back())) continue;
        push_top(tp, t, K);
    }
}
static void finish2() {
    QT("phase2");
    for (int t = 0; t < T_eff; t++) if (tcnt[t]) arrs.push_back(tcnt[t]);
    const uint64_t lo = keyed ? 0 : 1;
    if ((E - lo) * arrs.size() <= 8192 || arrs.size() == 1) {
        merge_range(lo, E, final_top);
        phase.store(DONE, std::memory_order_release);
        return;
    }
    n3 = (uint32_t)((E - lo + MCH - 1) / MCH);
    part_top.resize(n3);
    phase.store(3, std::memory_order_release);
}
static void merge_item(uint32_t it) {
    const uint64_t lo = keyed ? 0 : 1;
    uint64_t a = lo + (uint64_t)it * MCH, b = std::min<uint64_t>(E, a + MCH);
    merge_range(a, b, part_top[it]);
}
static void finish3() {
    for (auto& v : part_top) for (auto& x : v) push_top(final_top, x, K);
    phase.store(DONE, std::memory_order_release);
}

// Short spin, then yield: on a busy machine a waiting thread must not keep a preempted worker off its CPU.
static inline void wait_phase(int p) {
    for (uint32_t i = 0; phase.load(std::memory_order_acquire) < p; i++) {
        if (i < 256) _mm_pause();
        else sched_yield();
    }
}

static void run_phases(int tid) {
    uint32_t it;
    while ((it = next1.fetch_add(1, std::memory_order_relaxed)) < n1) {
        if (it < n1p) { pump_item((uint64_t)it * PCH, std::min<uint64_t>(TP.rows, (uint64_t)(it + 1) * PCH)); if (it + 1 == n1p) { QT("pumps"); } }
        else {
            uint64_t k = it - n1p;
            svc_item(k * VCH, std::min<uint64_t>(TV.rows, (k + 1) * VCH));
        }
        if (done1.fetch_add(1, std::memory_order_acq_rel) + 1 == n1) finish1();
    }
    wait_phase(2);
    if (phase.load(std::memory_order_acquire) == DONE) return;
    while ((it = next2.fetch_add(1, std::memory_order_relaxed)) < n2) {
        read_item(it, tid);
        if (done2.fetch_add(1, std::memory_order_acq_rel) + 1 == n2) finish2();
    }
    wait_phase(3);
    if (phase.load(std::memory_order_acquire) == DONE) return;
    while ((it = next3.fetch_add(1, std::memory_order_relaxed)) < n3) {
        merge_item(it);
        if (done3.fetch_add(1, std::memory_order_acq_rel) + 1 == n3) finish3();
    }
}

static void* worker(void* a);
static pthread_attr_t g_attr;
static char* stacks;
static void start_thread(int t) {
    pthread_attr_setstack(&g_attr, stacks + (uint64_t)t * STACK, STACK);
    pthread_t th;
    pthread_create(&th, &g_attr, worker, (void*)(intptr_t)t);
}
static void* worker(void* a) {
    int tid = (int)(intptr_t)a;
    if (tid == 1) {  // thread 1 spawns the rest, so the main thread starts working at once
        for (int t = 2; t < T_eff; t++) start_thread(t);
    }
    run_phases(tid);
    return nullptr;
}

// ------------------------------------------------------------------------------------------------
int main(int argc, char** argv) {
#ifdef QTIME
    qt0 = qnow();
#endif
    if (argc != 8) die("usage: query <store_dir> <num_threads> <model_prefix> <installed_before> <pressure> <kind> <cost>");
    const std::string dir = argv[1];
    int T = atoi(argv[2]);
    if (T < 1) T = 1;
    g_prefix = argv[3];
    if (!parse_date(argv[4], g_inst_before)) die("bad date $2");
    if (!parse_decimal(argv[5], g_pthr)) die("bad decimal $3");
    g_kind = argv[6];
    if (!parse_decimal(argv[7], g_cthr)) die("bad decimal $5");

    static const char* const wp[] = {"p_id", "p_model", "p_installed", nullptr};
    static const char* const wr[] = {"r_pump", "r_pressure", nullptr};
    static const char* const wv[] = {"v_pump", "v_kind", "v_cost", nullptr};
    static const char* const* const want[] = {wp, wr, wv};
    LTable tabs[3] = {LTable{"pump", false, 0, 65536, 0, {}}, LTable{"reading", false, 0, 65536, 0, {}}, LTable{"service", false, 0, 65536, 0, {}}};
    load_store(dir, tabs, 3, want);
    QT("loaded");
    for (auto& t : tabs) if (!t.found) die("missing table");
    TP = std::move(tabs[0]); TR = std::move(tabs[1]); TV = std::move(tabs[2]);
    p_id = &colof(TP, "p_id"); p_model = &colof(TP, "p_model"); p_inst = &colof(TP, "p_installed");
    r_pump = &colof(TR, "r_pump"); r_pr = &colof(TR, "r_pressure");
    v_pump = &colof(TV, "v_pump"); v_kind = &colof(TV, "v_kind"); v_cost = &colof(TV, "v_cost");

    // ---------------- facts / paths ----------------
    model_dict = p_model->enc == Enc::Dict;
    kind_dict = v_kind->enc == Enc::Dict;
    dmin = r_pump->min; dmax = r_pump->max;  // key domain = keys occurring in r_pump
    const bool direct = TR.rows && (uint64_t)(dmax - dmin) < (1ull << 26) && TP.rows < 0xFFFFFFFFull;
    range_ = direct ? (uint64_t)(dmax - dmin) + 1 : 0;
    auto vec_ok = [](const Column* c) { return c->enc == Enc::For && c->width <= 4; };
    simd_read = direct && vec_ok(r_pump) && vec_ok(r_pr);
    // v_pump idx computed in 32-bit lanes: only when every idx = v_pump - dmin lies in (-2^31, 2^31)
    simd_svc = direct && kind_dict && vec_ok(v_pump) && vec_ok(v_cost) &&
               v_pump->max - dmin < (1ll << 31) && v_pump->min - dmin > -(1ll << 31);
#ifndef HAVE_AVX512
    simd_read = simd_svc = false;
#endif
#ifdef FORCE  // test builds only: exercise the general code paths on the dev store
    if (FORCE & 1) simd_read = simd_svc = false;
    if (FORCE & 2) model_dict = kind_dict = false;
#endif
    {
        char pb[512];
        int n = snprintf(pb, sizeof pb,
                         "PATH p_model_dict=%s\nPATH v_kind_dict=%s\nPATH r_pump_key_range_direct=%s\n"
                         "PATH reading_widths_simd=%s\nPATH service_widths_simd=%s\n",
                         model_dict ? "fast" : "general", kind_dict ? "fast" : "general", direct ? "fast" : "general",
                         simd_read ? "fast" : "general", simd_svc ? "fast" : "general");
        ssize_t r = write(2, pb, (size_t)n); (void)r;
    }

    // ---------------- trivially empty cases ----------------
    if (TR.rows == 0 || TP.rows == 0 || TV.rows == 0) finish();
    if (g_pthr >= r_pr->max) finish();          // r_pressure > $3 impossible
    if (g_cthr >= v_cost->max) finish();        // v_cost > $5 impossible
    if (g_inst_before <= p_inst->min) finish(); // p_installed < $2 impossible
    if (kind_dict) {
        kind_code = v_kind->find_code(g_kind);
        if (kind_code < 0) finish();
    }
    if (model_dict) {
        model_ok.resize(p_model->dict_size);
        bool any = false;
        for (uint32_t c = 0; c < p_model->dict_size; c++) {
            model_ok[c] = model_pass_str(p_model->dict_entry(c));
            any |= model_ok[c];
        }
        if (!any) finish();
        model_ok32 = (uint32_t*)malloc(((size_t)p_model->dict_size + 16) * sizeof(uint32_t));
        for (uint32_t c = 0; c < p_model->dict_size; c++) model_ok32[c] = model_ok[c];
    }
    // predicates in the stored domain
    inst_all = g_inst_before > p_inst->max;
    inst_lim = (uint64_t)(g_inst_before - p_inst->base);  // > 0 since $2 > min >= base
    cost_lo = g_cthr < v_cost->min ? 0 : (uint64_t)(g_cthr + 1 - v_cost->base);
    pr_lo = g_pthr < r_pr->min ? 0 : (uint64_t)(g_pthr + 1 - r_pr->base);

#ifdef FORCE
    if (FORCE & 4) run_general(T);
#endif
    if (!direct) run_general(T);

    v_off = dmin - v_pump->base;
    r_off = (uint64_t)(dmin - r_pump->base);

    // ---------------- work plan ----------------
    n1p = (uint32_t)((TP.rows + PCH - 1) / PCH);
    n1 = n1p + (uint32_t)((TV.rows + VCH - 1) / VCH);
    for (uint64_t b = 0; b < TR.nblocks; b++) {
        if (r_pr->zmax(b) <= g_pthr) continue;
        uint64_t lo = TR.block_begin(b), hi = TR.block_end(b);
        for (uint64_t x = lo; x < hi; x += RCH) items2.push_back({x, std::min(hi, x + RCH)});
    }
    n2 = (uint32_t)items2.size();
    if (n2 == 0) finish();
    T_eff = (int)std::max<uint64_t>(1, std::min<uint64_t>((uint64_t)T, n2));
    {
        const uint64_t nw = range_ / 64 + 1;
        cnt_stride = pgup((range_ + 16) * 4) / 4;
        const uint64_t o_cand = 0, o_serv = o_cand + pgup((range_ + 16) * 4), o_bm = o_serv + pgup(range_ + 64),
                       o_sd = o_bm + pgup((nw + 8) * 8), o_cnt = o_sd + pgup((nw + 8) * 4),
                       o_stk = o_cnt + (uint64_t)T_eff * cnt_stride * 4, total = o_stk + (uint64_t)T_eff * STACK;
        void* a = mmap(nullptr, total, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
        if (a == MAP_FAILED) die("out of memory");
        arena = (char*)a;
        candrow = (uint32_t*)(arena + o_cand);
        servk = (uint8_t*)(arena + o_serv);
        bm = (uint64_t*)(arena + o_bm);
        rnk = (uint32_t*)(arena + o_sd);
        cnt_base = (uint32_t*)(arena + o_cnt);
        stacks = arena + o_stk;
        tcnt = (uint32_t**)calloc((size_t)T_eff, sizeof(uint32_t*));
    }

    QT("planned");
    if (T_eff > 1) {
        pthread_attr_init(&g_attr);
        pthread_attr_setdetachstate(&g_attr, PTHREAD_CREATE_DETACHED);
        start_thread(1);
    }
    run_phases(0);
    wait_phase(DONE);
    QT("done");

    std::vector<uint64_t> rows;
    for (auto& t : final_top) rows.push_back(candrow[t.ref] - 1);
    emit(final_top, rows);
    finish();
}
