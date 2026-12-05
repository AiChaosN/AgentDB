// query.cpp -- AgentDB query compiler output for template U1 (stage `optimize`):
//   SELECT s_region, year(r_day), month(r_day), count(*), sum(r_power), avg(r_flow)
//   FROM reading JOIN pump ON r_pump = p_id JOIN site ON p_site = s_id
//   WHERE r_state = $1 AND r_day >= $2 AND r_day < $3
//   GROUP BY 1,2,3 ORDER BY 1,2,3
// Usage: ./query <store_dir> <num_threads> <state> <day_from> <day_to>
#include "/path/to/AgentDB/ProbeExp/b3_pumps/published/store.h"

#include <immintrin.h>
#include <pthread.h>

#include <atomic>
#include <charconv>
#include <cstdio>
#include <cstring>
#include <functional>
#include <string>
#include <unordered_map>
#include <vector>

using namespace agentdb;

#ifndef RPT
#define RPT 200000   // rows in range per worker thread
#endif

static constexpr uint32_t BATCH = 2048;   // general (unpacked) kernels

static std::string g_err;   // PATH lines, written to stderr once at exit
static void path_line(const char* fact, bool fast) {
    g_err += "PATH ";
    g_err += fact;
    g_err += fast ? "=fast\n" : "=general\n";
}
static void flush_err() {
    if (!g_err.empty()) { ssize_t r = write(2, g_err.data(), g_err.size()); (void)r; g_err.clear(); }
}
[[noreturn]] static void violated(const char* what) {
    flush_err();
    fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    fflush(stderr);
    _exit(3);
}
[[noreturn]] static void finish(const std::string& out) {
    size_t off = 0;
    while (off < out.size()) {
        ssize_t w = write(1, out.data() + off, out.size() - off);
        if (w <= 0) break;
        off += (size_t)w;
    }
    flush_err();
    _exit(0);
}

// ------------------------------------------------------------------------------------------------
// Lean store opener: parses meta.txt and maps only the files of the columns this query touches,
// with exactly the layout rules of store.h (CATALOG §2/§4).
// ------------------------------------------------------------------------------------------------
static const void* map_file(const std::string& path) {
    int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) violated(("cannot open store file " + path).c_str());
    struct stat sb;
    if (fstat(fd, &sb) != 0) violated("fstat failed");
    size_t n = (size_t)sb.st_size;
    if (n == 0) { ::close(fd); return nullptr; }
    void* p = mmap(nullptr, n, PROT_READ, MAP_SHARED, fd, 0);
    ::close(fd);
    if (p == MAP_FAILED) violated("mmap failed");
    return p;
}
static std::string_view kv_get(std::string_view line, std::string_view key) {
    size_t i = 0;
    while (i < line.size()) {
        while (i < line.size() && (line[i] == ' ' || line[i] == '\t' || line[i] == '\r')) i++;
        size_t j = i;
        while (j < line.size() && line[j] != ' ' && line[j] != '\t' && line[j] != '\r') j++;
        std::string_view tok = line.substr(i, j - i);
        if (tok.size() > key.size() && tok[key.size()] == '=' && tok.substr(0, key.size()) == key)
            return tok.substr(key.size() + 1);
        i = j;
    }
    return {};
}
static int64_t kv_int(std::string_view line, const char* key, int64_t def = 0) {
    std::string_view v = kv_get(line, key);
    if (v.empty()) return def;
    int64_t x = 0;
    auto r = std::from_chars(v.data(), v.data() + v.size(), x);
    if (r.ec != std::errc()) violated("malformed number in meta.txt");
    return x;
}
struct LeanStore {
    Table R, P, S;   // only rows/block_rows/nblocks/sort_key are filled; columns are below
    Column r_pump, r_day, r_power, r_flow, r_state, p_id, p_site, s_id, s_region;
};
static void fill_col(Column& c, const Table& t, std::string_view line, const std::string& dir, bool want_zmap,
                     bool want_counts) {
    c.table = t.name;
    c.name = std::string(kv_get(line, "name"));
    c.type = std::string(kv_get(line, "type"));
    c.rows = t.rows; c.nblocks = t.nblocks; c.block_rows = t.block_rows;
    std::string_view k = kv_get(line, "kind"), e = kv_get(line, "enc");
    c.kind = k == "int" ? Kind::Int : k == "decimal" ? Kind::Decimal : k == "date" ? Kind::Date
           : k == "string" ? Kind::String : Kind::Char1;
    if (e == "seq") c.enc = Enc::Seq;
    else if (e == "for") c.enc = Enc::For;
    else if (e == "dict") c.enc = Enc::Dict;
    else if (e == "plain") c.enc = Enc::Plain;
    else if (e == "char1") c.enc = Enc::Char1;
    else violated("unknown encoding in meta.txt");
    c.width = (int)kv_int(line, "width");
    c.base = kv_int(line, "base"); c.min = kv_int(line, "min"); c.max = kv_int(line, "max");
    c.ndv = kv_int(line, "ndv", -1);
    c.sorted = kv_int(line, "sorted"); c.strict = kv_int(line, "strict"); c.unique = kv_int(line, "unique");
    c.dense = kv_int(line, "dense");
    c.min_len = (uint32_t)kv_int(line, "min_len"); c.max_len = (uint32_t)kv_int(line, "max_len");
    c.ascii = kv_int(line, "ascii");
    c.off_width = (int)kv_int(line, "off_width"); c.dict_size = (uint32_t)kv_int(line, "dict_size");
    if (c.enc == Enc::For && c.width != 1 && c.width != 2 && c.width != 4 && c.width != 8)
        violated("unexpected For width in meta.txt");
    const std::string pre = dir + "/" + t.name + "/" + c.name;
    if (c.enc == Enc::For || c.enc == Enc::Dict || c.enc == Enc::Char1) c.data = map_file(pre + ".data");
    if (want_zmap && c.is_numeric()) c.zmap = (const int64_t*)map_file(pre + ".zmap");
    if (c.enc == Enc::Plain) { c.off = map_file(pre + ".off"); c.bytes = (const char*)map_file(pre + ".str"); }
    if (c.enc == Enc::Dict) {
        c.dict_off = (const uint32_t*)map_file(pre + ".dictoff");
        c.dict_bytes = (const char*)map_file(pre + ".dictstr");
    }
    if (want_counts && (c.enc == Enc::Dict || c.enc == Enc::Char1)) c.counts = (const uint64_t*)map_file(pre + ".cnt");
}
static void open_store(const std::string& dir, LeanStore& L) {
    std::string meta;
    {
        int fd = ::open((dir + "/meta.txt").c_str(), O_RDONLY);
        if (fd < 0) violated("cannot open meta.txt");
        char buf[65536];
        ssize_t n;
        while ((n = read(fd, buf, sizeof buf)) > 0) meta.append(buf, (size_t)n);
        ::close(fd);
    }
    Table* cur = nullptr;
    unsigned seen = 0;
    size_t pos = 0;
    while (pos < meta.size()) {
        size_t nl = meta.find('\n', pos);
        if (nl == std::string::npos) nl = meta.size();
        std::string_view line(meta.data() + pos, nl - pos);
        pos = nl + 1;
        size_t f = 0;
        while (f < line.size() && (line[f] == ' ' || line[f] == '\t')) f++;
        line = line.substr(f);
        if (line.empty() || line[0] == '#') continue;
        if (line.substr(0, 6) == "table ") {
            std::string_view nm = kv_get(line, "name");
            cur = nm == "reading" ? &L.R : nm == "pump" ? &L.P : nm == "site" ? &L.S : nullptr;
            if (!cur) continue;
            cur->name = std::string(nm);
            cur->rows = (uint64_t)kv_int(line, "rows");
            cur->block_rows = (uint64_t)kv_int(line, "block_rows", 65536);
            cur->nblocks = (uint64_t)kv_int(line, "nblocks");
            std::string sk(kv_get(line, "sort_key")), c;
            for (char ch : sk) { if (ch == ',') { cur->sort_key.push_back(c); c.clear(); } else c += ch; }
            if (!c.empty()) cur->sort_key.push_back(c);
        } else if (line.substr(0, 4) == "col " && cur) {
            std::string_view nm = kv_get(line, "name");
            Column* c = nullptr; unsigned bit = 0; bool zm = false, cn = false;
            if (cur == &L.R) {
                if (nm == "r_pump") { c = &L.r_pump; bit = 1; }
                else if (nm == "r_day") { c = &L.r_day; bit = 2; zm = true; }
                else if (nm == "r_power") { c = &L.r_power; bit = 4; }
                else if (nm == "r_flow") { c = &L.r_flow; bit = 8; }
                else if (nm == "r_state") { c = &L.r_state; bit = 16; cn = true; }
            } else if (cur == &L.P) {
                if (nm == "p_id") { c = &L.p_id; bit = 32; }
                else if (nm == "p_site") { c = &L.p_site; bit = 64; }
            } else {
                if (nm == "s_id") { c = &L.s_id; bit = 128; }
                else if (nm == "s_region") { c = &L.s_region; bit = 256; }
            }
            if (!c) continue;
            fill_col(*c, *cur, line, dir, zm, cn);
            seen |= bit;
        }
    }
    if (seen != 511) violated("meta.txt lacks a table or column this query needs");
}

// "[-]Y...-M-D" (DuckDB date literal, validated). Returns false on malformed input.
static bool parse_date(const char* s, int64_t& out) {
    const char* p = s;
    while (*p == ' ') p++;
    bool neg = false;
    if (*p == '-') { neg = true; p++; }
    auto num = [&](int64_t& v, int maxd) {
        int n = 0; v = 0;
        while (*p >= '0' && *p <= '9' && n < maxd) { v = v * 10 + (*p - '0'); p++; n++; }
        return n > 0;
    };
    int64_t y, m, d;
    if (!num(y, 9)) return false;
    if (*p != '-') return false;
    p++;
    if (!num(m, 2)) return false;
    if (*p != '-') return false;
    p++;
    if (!num(d, 2)) return false;
    while (*p == ' ') p++;
    if (*p) return false;
    if (neg) y = -y;
    if (m < 1 || m > 12 || d < 1) return false;
    static const int mdays[12] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    bool leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    int dim = mdays[m - 1] + (m == 2 && leap);
    if (d > dim) return false;
    out = days_from_civil(y, (unsigned)m, (unsigned)d);
    return true;
}

static inline int64_t floordiv(int64_t a, int64_t b) { return a / b - ((a % b != 0) && ((a < 0) != (b < 0))); }
static inline int64_t month_index(int64_t day) {   // year*12 + (month-1)
    Ymd c = civil_from_days(day);
    return (int64_t)c.y * 12 + (int64_t)c.m - 1;
}

// Lower bound on a sorted numeric column using the zone maps first (touches one block only).
static uint64_t lb_row(const Table& t, const Column& c, int64_t v) {
    if (t.rows == 0 || v <= c.min) return 0;
    if (v > c.max) return t.rows;
    uint64_t lo = 0, hi = t.nblocks;
    while (lo < hi) { uint64_t mid = (lo + hi) / 2; if (c.zmax(mid) < v) lo = mid + 1; else hi = mid; }
    if (lo >= t.nblocks) return t.rows;
    uint64_t b = t.block_begin(lo), e = t.block_end(lo);
    uint64_t target = (uint64_t)(v - c.base);
    return c.visit([&](auto p) -> uint64_t {
        uint64_t l = b, h = e;
        while (l < h) { uint64_t mid = (l + h) / 2; if ((uint64_t)p[mid] < target) l = mid + 1; else h = mid; }
        return l;
    });
}

// sel[k] = offsets i in [0,n) with st[i] == c ; sel needs room for n + 64 entries.
template <class C>
static inline uint32_t select_eq(const C* st, uint32_t n, C c, uint32_t* sel) {
    uint32_t k = 0, i = 0;
#if defined(__AVX512BW__) && defined(__AVX512F__)
    if constexpr (sizeof(C) == 1) {
        const __m512i vc = _mm512_set1_epi8((char)c);
        const __m512i inc = _mm512_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15);
        const __m512i sixteen = _mm512_set1_epi32(16);
        for (; i + 64 <= n; i += 64) {
            __mmask64 m = _mm512_cmpeq_epi8_mask(_mm512_loadu_si512((const void*)(st + i)), vc);
            __m512i base = _mm512_add_epi32(inc, _mm512_set1_epi32((int)i));
            for (int q = 0; q < 4; q++) {
                __mmask16 mq = (__mmask16)(m >> (16 * q));
                _mm512_storeu_si512((void*)(sel + k), _mm512_maskz_compress_epi32(mq, base));
                k += (uint32_t)__builtin_popcount((unsigned)mq);
                base = _mm512_add_epi32(base, sixteen);
            }
        }
    }
#endif
    for (; i < n; i++) { sel[k] = i; k += (st[i] == c); }
    return k;
}

// ------------------------------------------------------------------------------------------------
// Packed kernel (sorted path): one uint64 per selected row = 1<<(bf+bw) | power<<bf | flow (stored domain).
// Field widths are derived from the recorded column maxima and the batch size, so no field can overflow.
// ------------------------------------------------------------------------------------------------
struct Pack { uint32_t B; int bf, bw; uint64_t one, mf, mw; };

template <class T> static inline __m512i load16_u32(const T* p) {
    if constexpr (sizeof(T) == 1) return _mm512_cvtepu8_epi32(_mm_loadu_si128((const __m128i*)p));
    else if constexpr (sizeof(T) == 2) return _mm512_cvtepu16_epi32(_mm256_loadu_si256((const __m256i*)p));
    else return _mm512_loadu_si512((const void*)p);
}
// For rows [0,n) of the given column pointers: pc[k] = pump - smin, vc[k] = packed value, for st == c.
// pc/vc need room for n + 16 entries.
template <class PT, class WT, class FT>
static inline uint32_t pack_select(const uint8_t* st, const PT* pump, const WT* pw, const FT* fl, uint32_t n,
                                   uint8_t c, uint32_t smin, const Pack& K, uint32_t* pc, uint64_t* vc) {
    uint32_t k = 0, i = 0;
    const __m128i vcmp = _mm_set1_epi8((char)c);
    const __m512i vsmin = _mm512_set1_epi32((int)smin);
    const __m128i shw = _mm_cvtsi32_si128(K.bf);
    const __m512i vone = _mm512_set1_epi64((long long)K.one);
    for (; i + 16 <= n; i += 16) {
        __mmask16 m = _mm_cmpeq_epi8_mask(_mm_loadu_si128((const __m128i*)(st + i)), vcmp);
        if (!m) continue;
        __m512i p = _mm512_sub_epi32(load16_u32(pump + i), vsmin);
        _mm512_storeu_si512((void*)(pc + k), _mm512_maskz_compress_epi32(m, p));
        __m512i w = load16_u32(pw + i), f = load16_u32(fl + i);
        __m512i w0 = _mm512_cvtepu32_epi64(_mm512_castsi512_si256(w));
        __m512i w1 = _mm512_cvtepu32_epi64(_mm512_extracti64x4_epi64(w, 1));
        __m512i f0 = _mm512_cvtepu32_epi64(_mm512_castsi512_si256(f));
        __m512i f1 = _mm512_cvtepu32_epi64(_mm512_extracti64x4_epi64(f, 1));
        __m512i v0 = _mm512_or_si512(_mm512_or_si512(_mm512_sll_epi64(w0, shw), f0), vone);
        __m512i v1 = _mm512_or_si512(_mm512_or_si512(_mm512_sll_epi64(w1, shw), f1), vone);
        __mmask8 m0 = (__mmask8)m, m1 = (__mmask8)(m >> 8);
        _mm512_storeu_si512((void*)(vc + k), _mm512_maskz_compress_epi64(m0, v0));
        uint32_t k0 = k + (uint32_t)__builtin_popcount((unsigned)m0);
        _mm512_storeu_si512((void*)(vc + k0), _mm512_maskz_compress_epi64(m1, v1));
        k = k0 + (uint32_t)__builtin_popcount((unsigned)m1);
    }
    for (; i < n; i++) {
        if (st[i] != c) continue;
        pc[k] = (uint32_t)pump[i] - smin;
        vc[k] = K.one | ((uint64_t)pw[i] << K.bf) | (uint64_t)fl[i];
        k++;
    }
    return k;
}
// Calls f with a typed pointer for a For column of width 1/2/4 (caller checked).
template <class F> static inline void with_u(const Column& c, F&& f) {
    switch (c.width) {
        case 1: f((const uint8_t*)c.data); break;
        case 2: f((const uint16_t*)c.data); break;
        default: f((const uint32_t*)c.data); break;
    }
}

static int bits_for(unsigned __int128 x) {   // bits needed to hold values 0..x
    int b = 0;
    while (x) { b++; x >>= 1; }
    return b;
}

struct Rec { int64_t month; uint32_t g; int64_t cnt, pw, fl; };  // logical sums of one work item
struct Item { uint64_t b, e; int64_t month; };
struct Acc { int64_t cnt = 0, pw = 0, fl = 0; };

// ---- thread tree: thread t starts 2t+1 and 2t+2, then works; main waits on a counter ----------------------------
static std::function<void(int)>* g_work = nullptr;
static int g_nthreads = 1;
static std::atomic<int> g_done{0};
static pthread_attr_t g_attr;
static void spawn_children(int tid);
static void* thread_entry(void* a) {
    int tid = (int)(intptr_t)a;
    spawn_children(tid);
    (*g_work)(tid);
    g_done.fetch_add(1, std::memory_order_release);
    return nullptr;
}
static void spawn_children(int tid) {
    for (int c = 2 * tid + 1; c <= 2 * tid + 2 && c < g_nthreads; c++) {
        pthread_t th;
        if (pthread_create(&th, &g_attr, thread_entry, (void*)(intptr_t)c) != 0) {
            // could not start a thread: do its work (and its subtree's) inline
            thread_entry((void*)(intptr_t)c);
        } else {
            pthread_detach(th);
        }
    }
}
static void run_threads(int T, std::function<void(int)>& work) {
    g_work = &work;
    g_nthreads = T;
    pthread_attr_init(&g_attr);
    pthread_attr_setstacksize(&g_attr, 1 << 20);
    spawn_children(0);
    work(0);
    for (int spin = 0; g_done.load(std::memory_order_acquire) < T - 1; spin++) {
        if (spin < 2000) _mm_pause(); else sched_yield();
    }
}

int main(int argc, char** argv) {
    if (argc < 6) {
        fprintf(stderr, "usage: %s <store_dir> <num_threads> <state> <day_from> <day_to>\n", argv[0]);
        return 2;
    }
    const std::string dir = argv[1];
    int T = atoi(argv[2]);
    if (T < 1) T = 1;
    const char* p_state = argv[3];
    int64_t lo_day, hi_day;
    if (!parse_date(argv[4], lo_day) || !parse_date(argv[5], hi_day)) {
        fprintf(stderr, "invalid date parameter\n");
        return 2;
    }
    std::string out;
    // Parameter-only emptiness (no store fact involved): state must be exactly one byte, range non-empty.
    if (strlen(p_state) != 1 || hi_day <= lo_day) finish(out);
    const uint8_t sbyte = (uint8_t)p_state[0];

    static LeanStore L;
    open_store(dir, L);
    const Table& R = L.R;
    const Table& P = L.P;
    const Table& S = L.S;
    const Column& r_pump = L.r_pump;
    const Column& r_day = L.r_day;
    const Column& r_power = L.r_power;
    const Column& r_flow = L.r_flow;
    const Column& r_state = L.r_state;
    const Column& p_id = L.p_id;
    const Column& p_site = L.p_site;
    const Column& s_id = L.s_id;
    const Column& s_region = L.s_region;

    if (R.rows == 0 || P.rows == 0 || S.rows == 0) finish(out);
    if (!r_pump.is_numeric() || !r_day.is_numeric() || !r_power.is_numeric() || !r_flow.is_numeric() ||
        !p_id.is_numeric() || !p_site.is_numeric() || !s_id.is_numeric() || r_pump.enc == Enc::Dict ||
        r_pump.enc == Enc::Plain || r_day.enc == Enc::Dict || r_day.enc == Enc::Plain || r_power.enc == Enc::Dict ||
        r_power.enc == Enc::Plain || r_flow.enc == Enc::Dict || r_flow.enc == Enc::Plain || p_id.enc == Enc::Dict ||
        p_id.enc == Enc::Plain || p_site.enc == Enc::Dict || p_site.enc == Enc::Plain || s_id.enc == Enc::Dict ||
        s_id.enc == Enc::Plain || r_day.zmap == nullptr)
        violated("numeric column with a non-numeric encoding");
    if (s_region.enc != Enc::Dict && s_region.enc != Enc::Plain) violated("s_region is neither Dict nor Plain");

    // ---- state predicate: code to compare against --------------------------------------------------------------
    uint32_t scode;
    if (r_state.enc == Enc::Char1) {
        scode = sbyte;
        bool absent = r_state.counts == nullptr || r_state.counts[sbyte] == 0;
        path_line("r_state_count_zero", absent);
        if (absent) finish(out);
    } else if (r_state.enc == Enc::Dict) {
        char sb[1] = {(char)sbyte};
        int64_t c = r_state.find_code(std::string_view(sb, 1));
        path_line("r_state_count_zero", c < 0);
        if (c < 0) finish(out);
        scode = (uint32_t)c;
    } else {
        violated("r_state is neither Char1 nor Dict encoded");
    }
    const bool state_u8 = r_state.enc == Enc::Char1 || r_state.width == 1;

    // ---- day range ----------------------------------------------------------------------------------------------
    {
        bool outside = hi_day <= r_day.min || lo_day > r_day.max;
        path_line("r_day_minmax_prune", outside);
        if (outside) finish(out);
    }
#ifdef FORCE_GENERAL
    const bool day_sorted = false;
#else
    const bool day_sorted = r_day.sorted;
#endif
    path_line("r_day_sorted", day_sorted);

    // Work: the row range is split into Tw contiguous per-thread ranges (page-table locality), each cut at month
    // boundaries (sorted path) and into items of at most CH rows; idle threads steal from the other queues.
    uint64_t rlo = 0, rhi = R.rows;
    if (day_sorted) {
        rlo = lb_row(R, r_day, lo_day);
        rhi = lb_row(R, r_day, hi_day);
        if (rlo >= rhi) finish(out);
    }
    const uint64_t work_rows = rhi - rlo;
#ifndef TCAP
#define TCAP 12
#endif
    // Thread count: page faults on the mapped columns scale only to ~8-16 threads (measured), so use one thread per
    // RPT rows and at most TCAP threads unless the range is very large.
    int Tw = (int)std::min<uint64_t>((uint64_t)T, std::max<uint64_t>(1, work_rows / RPT));
    if (work_rows < (16ull << 20)) Tw = std::min(Tw, TCAP);
    std::vector<Item> segs;
    if (day_sorted) {
        uint64_t cur = rlo;
        while (cur < rhi) {
            int64_t d = r_day.get(cur);
            Ymd c = civil_from_days(d);
            int64_t next_first = c.m == 12 ? days_from_civil((int64_t)c.y + 1, 1, 1) : days_from_civil(c.y, c.m + 1, 1);
            uint64_t end = std::min(rhi, lb_row(R, r_day, next_first));
            if (end <= cur) violated("r_day not sorted as recorded");
            segs.push_back({cur, end, (int64_t)c.y * 12 + c.m - 1});
            cur = end;
        }
    } else {
        segs.push_back({rlo, rhi, 0});
    }
    const uint64_t CH = 65536;
    std::vector<Item> items;
    std::vector<uint64_t> qbeg;   // items of thread t: [qbeg[t], qbeg[t+1])
    {
        size_t si = 0;
        for (int t = 0; t < Tw; t++) {
            uint64_t tb = rlo + work_rows * (uint64_t)t / (uint64_t)Tw, te = rlo + work_rows * (uint64_t)(t + 1) / (uint64_t)Tw;
            qbeg.push_back(items.size());
            while (si < segs.size() && segs[si].e <= tb) si++;
            for (size_t s = si; s < segs.size() && segs[s].b < te; s++) {
                uint64_t b = std::max(tb, segs[s].b), e = std::min(te, segs[s].e);
                if (b >= e) continue;
                uint64_t nch = (e - b + CH - 1) / CH;
                for (uint64_t k = 0; k < nch; k++)
                    items.push_back({b + (e - b) * k / nch, b + (e - b) * (k + 1) / nch, segs[s].month});
            }
        }
        qbeg.push_back(items.size());
    }

    // ---- regions: rank (sort order) per site row -----------------------------------------------------------------
#ifdef FORCE_GENERAL
    const bool region_dict = false;
#else
    const bool region_dict = s_region.enc == Enc::Dict;
#endif
    path_line("s_region_dict", region_dict);
    uint32_t nreg = 0;
    std::vector<std::string_view> reg_names;   // general path only
    std::vector<uint32_t> site_rank;           // general path only
    if (region_dict) {
        nreg = s_region.dict_size;
    } else {
        std::vector<std::string_view> all(S.rows);
        for (uint64_t i = 0; i < S.rows; i++) all[i] = s_region.str(i);
        reg_names = all;
        std::sort(reg_names.begin(), reg_names.end());   // string_view compare = unsigned bytewise
        reg_names.erase(std::unique(reg_names.begin(), reg_names.end()), reg_names.end());
        nreg = (uint32_t)reg_names.size();
        site_rank.resize(S.rows);
        for (uint64_t i = 0; i < S.rows; i++)
            site_rank[i] = (uint32_t)(std::lower_bound(reg_names.begin(), reg_names.end(), all[i]) - reg_names.begin());
    }
    const uint32_t NONE = nreg;   // group slot for rows without a join partner (never output)
    const uint32_t NS = nreg + 1; // number of group slots

    // site key -> rank
#ifdef FORCE_GENERAL
    const bool sid_dense = false;
#else
    const bool sid_dense = s_id.dense;
#endif
    path_line("s_id_dense", sid_dense);
    std::vector<std::pair<int64_t, uint32_t>> site_by_key;   // general: (s_id, rank) sorted
    if (!sid_dense) {
        site_by_key.resize(S.rows);
        for (uint64_t i = 0; i < S.rows; i++)
            site_by_key[i] = {s_id.get(i), region_dict ? s_region.code(i) : site_rank[i]};
        std::sort(site_by_key.begin(), site_by_key.end());
    }
    auto rank_of_site_row = [&](uint64_t row) -> uint32_t { return region_dict ? s_region.code(row) : site_rank[row]; };
    auto rank_of_site_key = [&](int64_t key) -> uint32_t {
        if (sid_dense) {
            int64_t row = key - s_id.base;
            if (row < 0 || (uint64_t)row >= S.rows) return NONE;
            return rank_of_site_row((uint64_t)row);
        }
        auto it = std::lower_bound(site_by_key.begin(), site_by_key.end(), std::make_pair(key, (uint32_t)0));
        if (it == site_by_key.end() || it->first != key) return NONE;
        return it->second;
    };

    // pump lookup: table indexed by (stored r_pump value - stored min) -> region rank
#ifdef FORCE_GENERAL
    const bool pid_dense = false;
#else
    const bool pid_dense = p_id.dense;
#endif
    path_line("p_id_dense", pid_dense);
    const uint64_t smin = (uint64_t)(r_pump.min - r_pump.base);
    const uint64_t ntab = (uint64_t)(r_pump.max - r_pump.min) + 1;
#ifdef FORCE_GENERAL
    const bool tab_ok = getenv("FORCE_BSEARCH") == nullptr && ntab <= std::max<uint64_t>(1u << 22, 16 * P.rows);
#else
    const bool tab_ok = ntab <= std::max<uint64_t>(1u << 22, 16 * P.rows);
#endif
    path_line("r_pump_range_small", tab_ok);
    std::vector<std::pair<int64_t, uint32_t>> pump_by_key;   // used if !tab_ok, or to fill the table if !pid_dense
    if (!pid_dense || !tab_ok) {
        pump_by_key.resize(P.rows);
        for (uint64_t i = 0; i < P.rows; i++) pump_by_key[i] = {p_id.get(i), rank_of_site_key(p_site.get(i))};
        std::sort(pump_by_key.begin(), pump_by_key.end());
    }
    auto rank_of_pump_key = [&](int64_t key) -> uint32_t {
        if (pid_dense) {
            int64_t row = key - p_id.base;
            if (row < 0 || (uint64_t)row >= P.rows) return NONE;
            return rank_of_site_key(p_site.get((uint64_t)row));
        }
        auto it = std::lower_bound(pump_by_key.begin(), pump_by_key.end(), std::make_pair(key, (uint32_t)0));
        if (it == pump_by_key.end() || it->first != key) return NONE;
        return it->second;
    };
    const bool tab16 = NS <= 65536;
    std::vector<uint16_t> tab_16;
    std::vector<uint32_t> tab_32;
    if (tab_ok) { if (tab16) tab_16.resize(ntab); else tab_32.resize(ntab); }
    const uint64_t TAB_CHUNK = 4096;
    const uint64_t n_tab_chunks = tab_ok ? (ntab + TAB_CHUNK - 1) / TAB_CHUNK : 0;
    // direct fill (p_id dense, s_id dense, s_region Dict): tab[s] = code[p_site[key - p_id.base] - s_id.base]
    const bool tab_direct = pid_dense && sid_dense && region_dict && p_site.enc == Enc::For;
    auto fill_tab = [&](uint64_t b, uint64_t e) {
        if (tab_direct) {
            p_site.visit([&](auto ps) { s_region.visit_codes([&](auto codes) {
                const int64_t kb = r_pump.min - p_id.base;   // pump row of tab entry 0
                for (uint64_t s = b; s < e; s++) {
                    int64_t row = kb + (int64_t)s;
                    uint32_t r = NONE;
                    if (row >= 0 && (uint64_t)row < P.rows) {
                        int64_t srow = p_site.base + (int64_t)ps[row] - s_id.base;
                        if (srow >= 0 && (uint64_t)srow < S.rows) r = codes[srow];
                    }
                    if (tab16) tab_16[s] = (uint16_t)r; else tab_32[s] = r;
                }
            }); });
        } else {
            for (uint64_t s = b; s < e; s++) {
                uint32_t r = rank_of_pump_key(r_pump.min + (int64_t)s);
                if (tab16) tab_16[s] = (uint16_t)r; else tab_32[s] = r;
            }
        }
    };

    // ---- packed kernel eligibility (sorted path) ----------------------------------------------------------------
    Pack K{};
    bool packed = false;
    if (day_sorted && tab_ok && state_u8 && r_pump.enc == Enc::For && r_pump.width <= 4 && r_power.enc == Enc::For &&
        r_power.width <= 4 && r_flow.enc == Enc::For && r_flow.width <= 4 && smin <= 0xFFFFFFFFull) {
        const uint64_t mw = (uint64_t)(r_power.max - r_power.base), mf = (uint64_t)(r_flow.max - r_flow.base);
        for (uint32_t B = 4096; B >= 512 && !packed; B /= 2) {
            int bc = bits_for(B), bw = bits_for((unsigned __int128)B * mw), bf = bits_for((unsigned __int128)B * mf);
            if (bc + bw + bf <= 64) {
                packed = true;
                K.B = B; K.bf = bf; K.bw = bw;
                K.one = (uint64_t)1 << (bf + bw);
                K.mf = bf >= 64 ? ~0ull : (((uint64_t)1 << bf) - 1);
                K.mw = bw >= 64 ? ~0ull : (((uint64_t)1 << bw) - 1);
            }
        }
    }
#ifdef FORCE_UNPACKED
    packed = false;
#endif
    path_line("r_power_r_flow_max_pack", packed);
    // Kernel choice by the state's share of rows (exact per-value counts from .cnt): rare states use an index
    // selection over 64 rows at a time (branch-free) and touch only the matching rows.
    bool sparse = false;
    if (packed) {
        uint64_t nsel = r_state.counts ? r_state.counts[scode] : R.rows;
        sparse = (double)nsel < 0.3 * (double)R.rows;
#ifdef FORCE_SPARSE
        sparse = true;
#endif
        path_line("r_state_sparse", sparse);
    }
    // accumulator copies: 4 interleaved copies when cheap to flush, else 1 copy; flush by full scan when the slot
    // count is small relative to a batch, else by re-walking the batch's selected rows.
#ifdef FORCE_RESCAN   // test hook: single copy, flush by re-walking the selected rows, smallest batch
    if (packed) K.B = 512;
    const uint32_t NCOPY = 1;
    const bool flush_scan = false;
#else
    const uint32_t NCOPY = packed && 4ull * NS <= K.B / 4 ? 4 : 1;
    const bool flush_scan = packed && (uint64_t)NCOPY * NS <= K.B / 2;
#endif

    // general month computation (unsorted path): lookup table over the clamped day range when it is small
    const int64_t dlo = std::max(lo_day, r_day.min), dhi = std::min(hi_day - 1, r_day.max);   // inclusive
    std::vector<int32_t> month_lut;
    if (!day_sorted && dhi - dlo < (1 << 22)) {
        month_lut.resize((size_t)(dhi - dlo + 1));
        for (int64_t d = dlo; d <= dhi; d++) month_lut[(size_t)(d - dlo)] = (int32_t)month_index(d);
    }

    // ---- per-thread scratch, allocated here (one arena) -----------------------------------------------------------
    struct Scratch {
        std::vector<int64_t> cnt, pw, fl;
        std::vector<uint32_t> touched, sel, g, pc;
        std::vector<int32_t> mo;
        std::vector<uint64_t> vc, acc;
        std::vector<Rec> recs;
    };
    std::vector<Scratch> scr(Tw);
    for (int t = 0; t < Tw; t++) {
        Scratch& s = scr[t];
        s.cnt.assign(NS, 0); s.pw.assign(NS, 0); s.fl.assign(NS, 0);
        s.touched.reserve(NS);
        s.recs.reserve(64);
        if (packed) {
            s.pc.resize(K.B + 64); s.vc.resize(K.B + 64); s.acc.assign((size_t)NCOPY * NS + 8, 0);
            s.sel.resize(K.B + 64);
        } else {
            s.sel.resize(BATCH + 64); s.g.resize(BATCH + 64); s.mo.resize(BATCH + 64);
        }
    }

    // ---- parallel execution -------------------------------------------------------------------------------------
    std::atomic<uint64_t> next_tab{0};
    struct alignas(64) Cursor { std::atomic<uint64_t> v; };
    std::vector<Cursor> qcur(Tw);
    for (int t = 0; t < Tw; t++) qcur[t].v.store(qbeg[t], std::memory_order_relaxed);
    auto next_item = [&](int tid, uint64_t& it) -> bool {
        for (int k = 0; k < Tw; k++) {
            int q = tid + k < Tw ? tid + k : tid + k - Tw;
            if (qcur[q].v.load(std::memory_order_relaxed) >= qbeg[q + 1]) continue;
            uint64_t i = qcur[q].v.fetch_add(1, std::memory_order_relaxed);
            if (i < qbeg[q + 1]) { it = i; return true; }
        }
        return false;
    };
    std::atomic<uint64_t> tab_done{0};   // number of finished table chunks (no thread barrier)

    std::function<void(int)> worker = [&](int tid) {
        // phase 1: fill the pump -> region table
        if (tab_ok) {
            uint64_t c;
            while ((c = next_tab.fetch_add(1, std::memory_order_relaxed)) < n_tab_chunks) {
                uint64_t b = c * TAB_CHUNK, e = std::min(ntab, b + TAB_CHUNK);
                fill_tab(b, e);
                tab_done.fetch_add(1, std::memory_order_acq_rel);
            }
        }
        Scratch& S_ = scr[tid];
        int64_t* cnt = S_.cnt.data();
        int64_t* pw = S_.pw.data();
        int64_t* fl = S_.fl.data();
        std::vector<uint32_t>& touched = S_.touched;
        std::vector<Rec>& myrecs = S_.recs;
        for (int spin = 0; tab_done.load(std::memory_order_acquire) < n_tab_chunks; spin++) {
            if (spin < 256) _mm_pause(); else sched_yield();
        }
        auto emit = [&](int64_t month) {
            for (uint32_t gg : touched) {
                if (gg != NONE)
                    myrecs.push_back({month, gg, cnt[gg], pw[gg] + r_power.base * cnt[gg], fl[gg] + r_flow.base * cnt[gg]});
                cnt[gg] = pw[gg] = fl[gg] = 0;
            }
            touched.clear();
        };

        if (packed) {
            uint32_t* pc = S_.pc.data();
            uint64_t* vc = S_.vc.data();
            uint64_t* acc = S_.acc.data();
            uint32_t* sel = S_.sel.data();
            const uint8_t* stp = (const uint8_t*)r_state.data;
            const uint8_t c8 = (uint8_t)scode;
            const int sh_c = K.bf + K.bw;
            auto unpack_add = [&](uint32_t gg, uint64_t v) {
                int64_t n = (int64_t)(v >> sh_c);
                if (cnt[gg] == 0) touched.push_back(gg);
                cnt[gg] += n;
                pw[gg] += (int64_t)((v >> K.bf) & K.mw);
                fl[gg] += (int64_t)(v & K.mf);
            };
            with_u(r_pump, [&](auto PP) { with_u(r_power, [&](auto WP) { with_u(r_flow, [&](auto FP) {
                auto run = [&](auto tab) {
                    uint32_t kacc = 0;
                    auto flush_all = [&]() {
                        for (uint32_t cp = 0; cp < NCOPY; cp++) {
                            uint64_t* a = acc + (size_t)cp * NS;
                            for (uint32_t gg = 0; gg < NS; gg++) {
                                uint64_t v = a[gg];
                                if (v) { unpack_add(gg, v); a[gg] = 0; }
                            }
                        }
                        kacc = 0;
                    };
                    uint64_t it;
                    while (next_item(tid, it)) {
                        const Item I = items[it];
                        for (uint64_t bb = I.b; bb < I.e; bb += K.B) {
                            uint32_t n = (uint32_t)std::min<uint64_t>(K.B, I.e - bb);
                            uint32_t k;
                            if (sparse) {
                                k = select_eq<uint8_t>(stp + bb, n, c8, sel);
                                const auto *pp = PP + bb, *wp = WP + bb, *fp = FP + bb;
                                for (uint32_t j = 0; j < k; j++) {
                                    uint32_t s = sel[j];
                                    pc[j] = (uint32_t)pp[s] - (uint32_t)smin;
                                    vc[j] = K.one | ((uint64_t)wp[s] << K.bf) | (uint64_t)fp[s];
                                }
                            } else {
                                k = pack_select(stp + bb, PP + bb, WP + bb, FP + bb, n, c8, (uint32_t)smin, K, pc, vc);
                            }
                            if (!k) continue;
                            // packed fields stay exact while at most K.B rows were added since the last flush
                            if (flush_scan && kacc + k > K.B) flush_all();
                            if (NCOPY == 4) {
                                uint64_t *a0 = acc, *a1 = acc + NS, *a2 = acc + 2 * NS, *a3 = acc + 3 * NS;
                                uint32_t j = 0;
                                for (; j + 4 <= k; j += 4) {
                                    a0[tab[pc[j]]] += vc[j];
                                    a1[tab[pc[j + 1]]] += vc[j + 1];
                                    a2[tab[pc[j + 2]]] += vc[j + 2];
                                    a3[tab[pc[j + 3]]] += vc[j + 3];
                                }
                                for (; j < k; j++) a0[tab[pc[j]]] += vc[j];
                            } else {
                                for (uint32_t j = 0; j < k; j++) acc[tab[pc[j]]] += vc[j];
                            }
                            if (flush_scan) {
                                kacc += k;
                            } else {   // NCOPY == 1: flush the slots of this batch's rows
                                for (uint32_t j = 0; j < k; j++) {
                                    uint32_t gg = tab[pc[j]];
                                    uint64_t v = acc[gg];
                                    if (v) { unpack_add(gg, v); acc[gg] = 0; }
                                }
                            }
                        }
                        if (kacc) flush_all();
                        emit(I.month);
                    }
                };
                if (tab16) run(tab_16.data()); else run(tab_32.data());
            }); }); });
            return;
        }

        // ---- general kernels (selection vector, unpacked int64 sums) ----
        uint32_t* sel = S_.sel.data();
        uint32_t* g = S_.g.data();
        int32_t* mo = S_.mo.data();
        std::unordered_map<uint64_t, Acc> hm;   // unsorted path: key = (month - mbase) * NS + g
        const int64_t mbase = month_index(dlo);

        auto do_regions = [&](uint64_t bb, uint32_t k) {
            if (tab_ok) {
                r_pump.visit([&](auto p) {
                    if (tab16) { const uint16_t* t = tab_16.data(); for (uint32_t j = 0; j < k; j++) g[j] = t[(uint64_t)p[bb + sel[j]] - smin]; }
                    else { const uint32_t* t = tab_32.data(); for (uint32_t j = 0; j < k; j++) g[j] = t[(uint64_t)p[bb + sel[j]] - smin]; }
                });
            } else {
                for (uint32_t j = 0; j < k; j++) g[j] = rank_of_pump_key(r_pump.get(bb + sel[j]));
            }
        };
        auto select = [&](uint64_t bb, uint32_t n) -> uint32_t {
            if (state_u8)
                return select_eq<uint8_t>((const uint8_t*)r_state.data + bb, n, (uint8_t)scode, sel);
            return select_eq<uint16_t>((const uint16_t*)r_state.data + bb, n, (uint16_t)scode, sel);
        };

        uint64_t it;
        while (next_item(tid, it)) {
            const Item I = items[it];
            if (day_sorted) {
                for (uint64_t bb = I.b; bb < I.e; bb += BATCH) {
                    uint32_t n = (uint32_t)std::min<uint64_t>(BATCH, I.e - bb);
                    uint32_t k = select(bb, n);
                    if (!k) continue;
                    do_regions(bb, k);
                    for (uint32_t j = 0; j < k; j++) { uint32_t gg = g[j]; if (cnt[gg]++ == 0) touched.push_back(gg); }
                    r_power.visit([&](auto p) { for (uint32_t j = 0; j < k; j++) pw[g[j]] += (int64_t)p[bb + sel[j]]; });
                    r_flow.visit([&](auto p) { for (uint32_t j = 0; j < k; j++) fl[g[j]] += (int64_t)p[bb + sel[j]]; });
                }
                emit(I.month);
            } else {
                const int64_t dlo_s = dlo - r_day.base, dhi_s = dhi - r_day.base;   // stored domain, inclusive
                for (uint64_t bb = I.b; bb < I.e; bb += BATCH) {
                    uint32_t n = (uint32_t)std::min<uint64_t>(BATCH, I.e - bb);
                    uint32_t k = select(bb, n);
                    if (!k) continue;
                    // day filter + month
                    uint32_t m = 0;
                    r_day.visit([&](auto p) {
                        for (uint32_t j = 0; j < k; j++) {
                            int64_t ds = (int64_t)p[bb + sel[j]];
                            bool keep = ds >= dlo_s && ds <= dhi_s;
                            sel[m] = sel[j];
                            if (keep) {
                                int64_t d = ds + r_day.base;
                                mo[m] = month_lut.empty() ? (int32_t)(month_index(d) - mbase) : (int32_t)(month_lut[(size_t)(d - dlo)] - mbase);
                            }
                            m += keep;
                        }
                    });
                    k = m;
                    if (!k) continue;
                    do_regions(bb, k);
                    r_power.visit([&](auto pp) { r_flow.visit([&](auto pf) {
                        for (uint32_t j = 0; j < k; j++) {
                            Acc& a = hm[(uint64_t)mo[j] * NS + g[j]];
                            a.cnt++;
                            a.pw += (int64_t)pp[bb + sel[j]];
                            a.fl += (int64_t)pf[bb + sel[j]];
                        }
                    }); });
                }
                for (auto& kv : hm) {
                    uint32_t gg = (uint32_t)(kv.first % NS);
                    int64_t mi = (int64_t)(kv.first / NS) + mbase;
                    const Acc& a = kv.second;
                    if (gg != NONE) myrecs.push_back({mi, gg, a.cnt, a.pw + r_power.base * a.cnt, a.fl + r_flow.base * a.cnt});
                }
                hm.clear();
            }
        }
    };
    run_threads(Tw, worker);

    // ---- merge and output ---------------------------------------------------------------------------------------
    std::vector<Rec> all;
    for (auto& s : scr) all.insert(all.end(), s.recs.begin(), s.recs.end());
    std::sort(all.begin(), all.end(), [](const Rec& a, const Rec& b) { return a.g != b.g ? a.g < b.g : a.month < b.month; });
    out.reserve(all.size() * 64);
    char buf[128];
    for (size_t i = 0; i < all.size();) {
        size_t j = i;
        int64_t cnt = 0;
        __int128 pw = 0, fl = 0;
        while (j < all.size() && all[j].g == all[i].g && all[j].month == all[i].month) {
            cnt += all[j].cnt; pw += all[j].pw; fl += all[j].fl; j++;
        }
        std::string_view name = region_dict ? s_region.dict_entry(all[i].g) : reg_names[all[i].g];
        out.append(name.data(), name.size());
        out.push_back('|');
        int64_t y = floordiv(all[i].month, 12), m = all[i].month - y * 12 + 1;
        char* e = format_int(y, buf); *e++ = '|';
        e = format_int(m, e); *e++ = '|';
        e = format_int(cnt, e); *e++ = '|';
        // sum(r_power): int128
        {
            unsigned __int128 u = pw < 0 ? (unsigned __int128)(-pw) : (unsigned __int128)pw;
            if (pw < 0) *e++ = '-';
            char tmp[48]; int n = 0;
            do { tmp[n++] = char('0' + (int)(u % 10)); u /= 10; } while (u);
            while (n) *e++ = tmp[--n];
        }
        *e++ = '|';
        // avg(r_flow): DuckDB decimal average = (long double)sum / ((long double)count * 100)
        double avg = (double)((long double)fl / ((long double)cnt * 100.0L));
        auto r = std::to_chars(e, buf + sizeof(buf) - 2, avg);
        e = r.ptr;
        *e++ = '\n';
        out.append(buf, (size_t)(e - buf));
        i = j;
    }
    finish(out);
}
