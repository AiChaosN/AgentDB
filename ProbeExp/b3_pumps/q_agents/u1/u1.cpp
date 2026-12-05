// u1: monthly energy and flow per region for running pumps.
//   SELECT s_region, year(r_day), month(r_day), count(*), sum(r_power), avg(r_flow)
//   FROM reading JOIN pump ON r_pump=p_id JOIN site ON p_site=s_id
//   WHERE r_state='R' AND r_day >= '2025-03-01' AND r_day < '2025-09-01'
//   GROUP BY 1,2,3 ORDER BY 1,2,3
// Usage: ./u1 <store_dir> <num_threads>
//
// Plan: binary-search the r_day row range of every month (sorted fact), build a pump-key -> region-rank LUT
// (u8) in parallel, then scan the slice with a branch-free kernel that scatters count/sum(power)/sum(flow)
// into 4 replicated per-task accumulator sets (stored domain, u64), flushed into per-thread i128 totals.
// Every fast path is guarded by a store fact; otherwise a generic decode path runs (any enc/width, unsorted
// r_day, hash-map joins, Plain regions).
#include "/path/to/AgentDB/ProbeExp/b3_pumps/published/store.h"

#include <pthread.h>

#include <charconv>
#include <functional>

#include <unordered_map>

using namespace agentdb;
typedef unsigned __int128 u128;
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

// ------------------------------------------------------------------------------------------------
// Lean store opener: parses meta.txt like store.h's Store::load_meta, but mmaps only the files of the
// columns this query touches (the full Store::open maps ~60 files). Mappings live until _exit.
// ------------------------------------------------------------------------------------------------
static const void* map_file(const std::string& path) {
    int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) fail("cannot open " + path);
    struct stat sb;
    if (fstat(fd, &sb) != 0) fail("cannot stat " + path);
    size_t n = (size_t)sb.st_size;
    if (n == 0) { ::close(fd); return nullptr; }
    void* p = mmap(nullptr, n, PROT_READ, MAP_SHARED, fd, 0);
    ::close(fd);
    if (p == MAP_FAILED) fail("mmap failed: " + path);
    return p;
}

struct LeanStore {
    std::vector<Table> tables;
    const Table& table(std::string_view n) const {
        for (auto& t : tables) if (t.name == n) return t;
        fail("no table " + std::string(n));
    }
};

static bool wanted(std::string_view t, std::string_view c) {
    if (t == "reading") return c == "r_pump" || c == "r_day" || c == "r_flow" || c == "r_power" || c == "r_state";
    if (t == "pump") return c == "p_id" || c == "p_site";
    if (t == "site") return c == "s_id" || c == "s_region";
    return false;
}

static LeanStore open_store(const std::string& dir) {
    LeanStore s;
    std::string text;
    {
        int fd = ::open((dir + "/meta.txt").c_str(), O_RDONLY);
        if (fd < 0) fail("cannot open " + dir + "/meta.txt");
        char buf[65536];
        ssize_t r;
        while ((r = ::read(fd, buf, sizeof buf)) > 0) text.append(buf, (size_t)r);
        ::close(fd);
    }
    size_t pos = 0;
    std::vector<std::pair<std::string_view, std::string_view>> kv;
    auto get = [&](const char* k) -> std::string_view {
        for (auto& p : kv) if (p.first == k) return p.second;
        return std::string_view();
    };
    auto geti = [&](const char* k, int64_t def = 0) -> int64_t {
        std::string_view v = get(k);
        if (v.empty()) return def;
        return std::stoll(std::string(v));
    };
    while (pos < text.size()) {
        size_t eol = text.find('\n', pos);
        if (eol == std::string::npos) eol = text.size();
        std::string_view line(text.data() + pos, eol - pos);
        pos = eol + 1;
        if (line.empty() || line[0] == '#') continue;
        // tokenize
        std::string_view what;
        kv.clear();
        size_t i = 0;
        bool first = true;
        while (i < line.size()) {
            while (i < line.size() && isspace((unsigned char)line[i])) i++;
            size_t j = i;
            while (j < line.size() && !isspace((unsigned char)line[j])) j++;
            if (j > i) {
                std::string_view tok = line.substr(i, j - i);
                if (first) { what = tok; first = false; }
                else {
                    size_t e = tok.find('=');
                    if (e != std::string_view::npos) {
                        // later duplicates override earlier ones (as std::unordered_map assignment in store.h)
                        bool found = false;
                        for (auto& p : kv) if (p.first == tok.substr(0, e)) { p.second = tok.substr(e + 1); found = true; }
                        if (!found) kv.emplace_back(tok.substr(0, e), tok.substr(e + 1));
                    }
                }
            }
            i = j;
        }
        if (what == "table") {
            Table t;
            t.name = std::string(get("name"));
            t.rows = (uint64_t)geti("rows");
            t.block_rows = (uint64_t)geti("block_rows", 65536);
            t.nblocks = (uint64_t)geti("nblocks");
            std::string sk(get("sort_key")), cur;
            for (char ch : sk) { if (ch == ',') { t.sort_key.push_back(cur); cur.clear(); } else cur += ch; }
            if (!cur.empty()) t.sort_key.push_back(cur);
            s.tables.push_back(std::move(t));
        } else if (what == "col") {
            if (s.tables.empty()) fail("meta.txt: col before table");
            Table& t = s.tables.back();
            Column c;
            c.table = t.name; c.name = std::string(get("name")); c.type = std::string(get("type"));
            c.rows = t.rows; c.nblocks = t.nblocks; c.block_rows = t.block_rows;
            std::string_view k = get("kind"), e = get("enc");
            c.kind = k == "int" ? Kind::Int : k == "decimal" ? Kind::Decimal : k == "date" ? Kind::Date
                   : k == "string" ? Kind::String : Kind::Char1;
            c.enc = e == "seq" ? Enc::Seq : e == "for" ? Enc::For : e == "dict" ? Enc::Dict
                  : e == "plain" ? Enc::Plain : Enc::Char1;
            c.width = (int)geti("width");
            c.base = geti("base"); c.min = geti("min"); c.max = geti("max"); c.ndv = geti("ndv", -1);
            c.sorted = geti("sorted"); c.strict = geti("strict"); c.unique = geti("unique"); c.dense = geti("dense");
            c.min_len = (uint32_t)geti("min_len"); c.max_len = (uint32_t)geti("max_len"); c.ascii = geti("ascii");
            c.off_width = (int)geti("off_width"); c.dict_size = (uint32_t)geti("dict_size");
            if (wanted(t.name, c.name)) {
                std::string pre = dir + "/" + t.name + "/" + c.name;
                if (c.enc == Enc::For || c.enc == Enc::Dict || c.enc == Enc::Char1) c.data = map_file(pre + ".data");
                if (c.is_numeric() && c.name == "r_day") c.zmap = (const int64_t*)map_file(pre + ".zmap");
                if (c.enc == Enc::Plain) { c.off = map_file(pre + ".off"); c.bytes = (const char*)map_file(pre + ".str"); }
                if (c.enc == Enc::Dict) {
                    c.dict_off = (const uint32_t*)map_file(pre + ".dictoff");
                    c.dict_bytes = (const char*)map_file(pre + ".dictstr");
                }
                if (c.enc == Enc::Char1) c.counts = (const uint64_t*)map_file(pre + ".cnt");
            }
            t.cols.push_back(std::move(c));
        }
    }
    return s;
}

// ------------------------------------------------------------------------------------------------
// Threads: preallocated stacks (one mapping), spawned lazily while work remains.
// ------------------------------------------------------------------------------------------------
struct Pool {
    static constexpr size_t STACK = 1 << 20;
    char* stacks = nullptr;
    std::vector<pthread_t> tids;
    std::function<void(int)>* fn = nullptr;
    struct Arg { Pool* p; int id; };
    std::vector<Arg> args;
    static void* body(void* a) { Arg* x = (Arg*)a; (*x->p->fn)(x->id); return nullptr; }
};

static constexpr uint64_t TASK_ROWS = 32768;      // rows per scan task (<= 65536: per-task u64 sums are overflow-free)
static constexpr uint64_t LUT_MAX = 1ull << 28;   // max entries of the pump-key -> group direct-index table
static constexpr int REP = 4;                     // replicated accumulator sets in the fast kernel

struct Task { uint64_t b, e; uint32_t month; };   // month = UINT32_MAX: unsorted path, month per row

struct alignas(64) ThreadAcc {                     // per thread, logical values
    std::vector<uint64_t> cnt;
    std::vector<i128> pw, fl;
};

// Fast kernel: month constant per task, u8 LUT indexed by stored(r_pump) - pk_lo.
// Non-'R' rows go to the sentinel slot SENT (branch-free). REP replicated sets break store->load chains.
template <class PT, class FT, class WT>
__attribute__((noinline)) static void kern(const uint8_t* __restrict st, const PT* __restrict pump,
                                           const FT* __restrict flow, const WT* __restrict pw,
                                           const uint8_t* __restrict lut, uint64_t pk_lo, uint64_t b, uint64_t e,
                                           uint32_t SENT, uint32_t GP, uint64_t* __restrict C,
                                           uint64_t* __restrict P, uint64_t* __restrict F) {
    uint64_t i = b;
    for (; i + REP <= e; i += REP) {
#pragma GCC unroll 8
        for (int k = 0; k < REP; k++) {
            uint32_t g = lut[(uint64_t)pump[i + k] - pk_lo];
            uint32_t m = -(uint32_t)(st[i + k] == (uint8_t)'R');
            g = ((g & m) | (SENT & ~m)) + (uint32_t)k * GP;
            C[g]++; P[g] += (uint64_t)pw[i + k]; F[g] += (uint64_t)flow[i + k];
        }
    }
    for (; i < e; i++) {
        uint32_t g = lut[(uint64_t)pump[i] - pk_lo];
        uint32_t m = -(uint32_t)(st[i] == (uint8_t)'R');
        g = (g & m) | (SENT & ~m);
        C[g]++; P[g] += (uint64_t)pw[i]; F[g] += (uint64_t)flow[i];
    }
}

#if defined(__AVX512F__) && defined(__AVX512BW__)
#include <immintrin.h>
#define HAVE_KERN2 1
// Two-stage kernel for 16-bit power and flow (stored < 2^16), sub-chunks of 1024 rows:
//  (1) AVX-512: gather the LUT byte (reads 4 bytes: LUT is padded), select sentinel for non-'R', add the
//      replica offset, and pack one u64 per row = 1<<53 | power<<26 | flow.
//  (2) scalar: one read-modify-write per row W[g] += packed.
// Field bounds per sub-chunk (<= 1024 rows): count <= 1024 < 2^11 (bits 53..63), sum(power) and sum(flow)
// <= 1024*65535 < 2^26 (bits 26..51 / 0..25), so the fields never carry into each other.
static constexpr int REP2 = 2;
template <class PT>
__attribute__((noinline)) static void kern2(const uint8_t* __restrict st, const PT* __restrict pump,
                                            const uint16_t* __restrict flow, const uint16_t* __restrict pw,
                                            const uint8_t* __restrict lut, uint64_t pk_lo, uint64_t b, uint64_t e,
                                            uint32_t SENT, uint32_t GP, uint64_t* __restrict W,
                                            uint64_t* __restrict C, uint64_t* __restrict P, uint64_t* __restrict F) {
    alignas(64) uint32_t gb[1024];
    alignas(64) uint64_t vb[1024];
    const __m512i vlo = _mm512_set1_epi32((int)(uint32_t)pk_lo), vff = _mm512_set1_epi32(0xFF),
                  vR = _mm512_set1_epi32('R'), vS = _mm512_set1_epi32((int)SENT), one = _mm512_set1_epi64(1ll << 53);
    alignas(64) int32_t offs[16];
    for (int l = 0; l < 16; l++) offs[l] = (l % REP2) * (int32_t)GP;
    const __m512i voff = _mm512_load_si512(offs);
    for (uint64_t c = b; c < e; c += 1024) {
        const uint64_t n = std::min<uint64_t>(e - c, 1024);
        for (uint32_t x = 0; x < REP2 * GP; x++) W[x] = 0;
        uint64_t j = 0;
        for (; j + 16 <= n; j += 16) {
            const uint64_t i = c + j;
            __m512i p;
            if constexpr (sizeof(PT) == 2) p = _mm512_cvtepu16_epi32(_mm256_loadu_si256((const __m256i*)(pump + i)));
            else p = _mm512_loadu_si512((const void*)(pump + i));
            p = _mm512_sub_epi32(p, vlo);
            __m512i g = _mm512_and_si512(_mm512_i32gather_epi32(p, (const void*)lut, 1), vff);
            __m512i s = _mm512_cvtepu8_epi32(_mm_loadu_si128((const __m128i*)(st + i)));
            __mmask16 k = _mm512_cmpeq_epi32_mask(s, vR);
            g = _mm512_add_epi32(_mm512_mask_blend_epi32(k, vS, g), voff);
            _mm512_store_si512((void*)(gb + j), g);
            __m512i w0 = _mm512_cvtepu16_epi64(_mm_loadu_si128((const __m128i*)(pw + i)));
            __m512i w1 = _mm512_cvtepu16_epi64(_mm_loadu_si128((const __m128i*)(pw + i + 8)));
            __m512i f0 = _mm512_cvtepu16_epi64(_mm_loadu_si128((const __m128i*)(flow + i)));
            __m512i f1 = _mm512_cvtepu16_epi64(_mm_loadu_si128((const __m128i*)(flow + i + 8)));
            _mm512_store_si512((void*)(vb + j), _mm512_or_si512(_mm512_or_si512(one, _mm512_slli_epi64(w0, 26)), f0));
            _mm512_store_si512((void*)(vb + j + 8), _mm512_or_si512(_mm512_or_si512(one, _mm512_slli_epi64(w1, 26)), f1));
        }
        for (; j < n; j++) {
            const uint64_t i = c + j;
            uint32_t g = lut[(uint64_t)pump[i] - pk_lo];
            uint32_t m = -(uint32_t)(st[i] == (uint8_t)'R');
            gb[j] = ((g & m) | (SENT & ~m)) + (uint32_t)(j % REP2) * GP;
            vb[j] = (1ull << 53) | ((uint64_t)pw[i] << 26) | (uint64_t)flow[i];
        }
#pragma GCC unroll 8
        for (uint64_t q = 0; q < n; q++) W[gb[q]] += vb[q];
        for (uint32_t x = 0; x < REP2 * GP; x++) {
            const uint64_t w = W[x];
            const uint32_t g = x % GP;
            C[g] += w >> 53; P[g] += (w >> 26) & ((1ull << 27) - 1); F[g] += w & ((1ull << 26) - 1);
        }
    }
}
#endif

int main(int argc, char** argv) {
    if (argc < 3) { fprintf(stderr, "usage: %s <store_dir> <num_threads>\n", argv[0]); return 2; }
    const int T = std::max(1, atoi(argv[2]));
    LeanStore st = open_store(argv[1]);
    const Table &R = st.table("reading"), &P = st.table("pump"), &S = st.table("site");
    const Column &r_pump = R.col("r_pump"), &r_day = R.col("r_day"), &r_flow = R.col("r_flow"),
                 &r_power = R.col("r_power"), &r_state = R.col("r_state");
    const Column &p_id = P.col("p_id"), &p_site = P.col("p_site");
    const Column &s_id = S.col("s_id"), &s_region = S.col("s_region");

    // ---- encoding checks (store facts we dispatch on) ----
    if (!r_pump.is_numeric() || !r_day.is_numeric() || !r_flow.is_numeric() || !r_power.is_numeric() ||
        !p_id.is_numeric() || !p_site.is_numeric() || !s_id.is_numeric())
        violated("numeric encodings expected for keys/day/flow/power");
    if (r_state.enc != Enc::Char1) violated("r_state enc=char1");
    if (s_region.enc != Enc::Dict && s_region.enc != Enc::Plain) violated("s_region enc dict or plain");

    // ---- query constants: months covering [D0, D1) ----
    constexpr int64_t D0 = date("2025-03-01"), D1 = date("2025-09-01");
    std::vector<int64_t> mstart;   // month k covers days [mstart[k], mstart[k+1])
    std::vector<int> myear, mmon;
    {
        Ymd c = civil_from_days(D0);
        int y = c.y; unsigned m = c.m;
        int64_t d = D0;
        while (d < D1) {
            mstart.push_back(d); myear.push_back(y); mmon.push_back((int)m);
            if (++m == 13) { m = 1; y++; }
            d = std::min<int64_t>(days_from_civil(y, m, 1), D1);
        }
        mstart.push_back(D1);
    }
    const uint32_t NM = (uint32_t)myear.size();

    const uint8_t RB = (uint8_t)'R';
    if (R.rows == 0 || P.rows == 0 || S.rows == 0 || r_state.counts[RB] == 0 || r_day.max < D0 || r_day.min >= D1) {
        fflush(stdout);
        _exit(0);   // empty result
    }

    // ---- site row -> region rank (ranks follow memcmp order of the region strings) ----
    std::vector<uint32_t> reg_of_site(S.rows);
    std::vector<std::string_view> reg_name;
#ifndef TEST_PLAINREG
    if (s_region.enc == Enc::Dict) {
#else
    if (false) {
#endif
        s_region.visit_codes([&](auto codes) { for (uint64_t i = 0; i < S.rows; i++) reg_of_site[i] = codes[i]; });
        for (uint32_t c = 0; c < s_region.dict_size; c++) reg_name.push_back(s_region.dict_entry(c));
    } else {
        std::vector<std::string_view> v(S.rows);
        for (uint64_t i = 0; i < S.rows; i++) v[i] = s_region.str(i);
        reg_name = v;
        std::sort(reg_name.begin(), reg_name.end());
        reg_name.erase(std::unique(reg_name.begin(), reg_name.end()), reg_name.end());
        for (uint64_t i = 0; i < S.rows; i++)
            reg_of_site[i] = (uint32_t)(std::lower_bound(reg_name.begin(), reg_name.end(), v[i]) - reg_name.begin());
    }
    const uint32_t G = (uint32_t)reg_name.size();
    const uint32_t GP = G + 1;            // + sentinel slot (row filtered out / FK without parent)
    const uint32_t SENT = G;
    const uint32_t NG = NM * GP;          // month-major layout: x = month*GP + region

    // site key -> site row (dense s_id: array index; otherwise hash map)
    std::unordered_map<int64_t, uint32_t> site_map;
#ifndef TEST_NODENSE
    const bool site_dense = s_id.dense;
#else
    const bool site_dense = false;
#endif
    if (!site_dense) {
        site_map.reserve(S.rows * 2);
        for (uint64_t i = 0; i < S.rows; i++) site_map.emplace(s_id.get(i), (uint32_t)i);
    }
    auto region_of_site_key = [&](int64_t k) -> uint32_t {
        if (site_dense) {
            int64_t row = k - s_id.base;
            if (row < 0 || (uint64_t)row >= S.rows) return SENT;
            return reg_of_site[(size_t)row];
        }
        auto it = site_map.find(k);
        return it == site_map.end() ? SENT : reg_of_site[it->second];
    };

    // ---- reading row range -> tasks ----
    std::vector<Task> tasks;
#ifndef TEST_UNSORTED
    const bool day_sorted = r_day.sorted;
#else
    const bool day_sorted = false;
#endif
    if (day_sorted) {
        uint64_t prev = r_day.lower_bound_row(mstart[0]);
        for (uint32_t k = 0; k < NM; k++) {
            uint64_t b = prev, e = r_day.lower_bound_row(mstart[k + 1]);
            prev = e;
            for (uint64_t x = b; x < e; x += TASK_ROWS) tasks.push_back({x, std::min(e, x + TASK_ROWS), k});
        }
    } else {
        for (uint64_t blk = 0; blk < R.nblocks; blk++) {
            if (r_day.zmax(blk) < D0 || r_day.zmin(blk) >= D1) continue;
            uint64_t b = R.block_begin(blk), e = R.block_end(blk);
            for (uint64_t x = b; x < e; x += TASK_ROWS) tasks.push_back({x, std::min(e, x + TASK_ROWS), UINT32_MAX});
        }
    }
    if (tasks.empty()) { fflush(stdout); _exit(0); }

    // unsorted path: day -> month index
    std::vector<uint8_t> month_of_day;
    int64_t mday_lo = 0;
    if (!day_sorted) {
        if (NM >= 255) violated("too many months");
        int64_t a = std::max(D0, r_day.min), z = std::min(D1 - 1, r_day.max);
        mday_lo = a;
        month_of_day.assign((size_t)(z - a + 1), 0);
        for (int64_t d = a; d <= z; d++) {
            uint32_t k = 0;
            while (d >= mstart[k + 1]) k++;
            month_of_day[(size_t)(d - a)] = (uint8_t)k;
        }
    }

    // ---- pump key -> region: direct-index LUT over [r_pump.min, r_pump.max], or a hash map ----
    const uint64_t pk_lo = (uint64_t)(r_pump.min - r_pump.base);           // stored-domain min of r_pump
    const u128 pk_range = (u128)((i128)r_pump.max - (i128)r_pump.min) + 1;
#ifndef TEST_HASH
    const bool use_lut = pk_range <= LUT_MAX;
#else
    const bool use_lut = false;
#endif
#ifndef TEST_LUT32
    const bool lut8 = GP <= 256;
#else
    const bool lut8 = false;
#endif
    // LUT entries are all written by the build iff p_id is dense and covers [r_pump.min, r_pump.max]
    const bool lut_covered = use_lut && p_id.dense && p_id.min <= r_pump.min && p_id.max >= r_pump.max;
    uint8_t* lut_u8 = nullptr;
    uint32_t* lut_u32 = nullptr;
    std::unordered_map<int64_t, uint32_t> pump_map;   // fallback: p_id -> region
    if (use_lut) {
        if (lut8) {
            lut_u8 = (uint8_t*)malloc((size_t)pk_range + 64);
            if (!lut_u8) fail("out of memory");
            if (!lut_covered) memset(lut_u8, (int)SENT, (size_t)pk_range);
        } else {
            lut_u32 = (uint32_t*)malloc((size_t)pk_range * 4 + 64);
            if (!lut_u32) fail("out of memory");
            if (!lut_covered) for (size_t i = 0; i < (size_t)pk_range; i++) lut_u32[i] = SENT;
        }
    } else {
        pump_map.reserve(P.rows * 2);
        for (uint64_t i = 0; i < P.rows; i++) pump_map.emplace(p_id.get(i), region_of_site_key(p_site.get(i)));
    }
    const uint64_t PCH = 32768;
    const uint64_t n_pchunks = use_lut ? (P.rows + PCH - 1) / PCH : 0;
    auto build_chunk = [&](uint64_t c) {
        uint64_t b = c * PCH, e = std::min(P.rows, b + PCH);
        p_id.visit([&](auto ids) { p_site.visit([&](auto sites) {
            for (uint64_t i = b; i < e; i++) {
                int64_t key = p_id.base + (int64_t)ids[i];
                if (key < r_pump.min || key > r_pump.max) continue;     // never referenced by a reading
                uint32_t g = region_of_site_key(p_site.base + (int64_t)sites[i]);
                size_t idx = (size_t)(key - r_pump.min);
                if (lut8) lut_u8[idx] = (uint8_t)g; else lut_u32[idx] = g;
            }
        }); });
    };

#ifdef TEST_GENERIC
    const bool fast_ok = false &&
#else
    const bool fast_ok =
#endif
                         day_sorted && use_lut && lut8 && r_pump.enc == Enc::For && r_flow.enc == Enc::For &&
                         r_power.enc == Enc::For && (r_pump.width == 2 || r_pump.width == 4) &&
                         (r_flow.width == 2 || r_flow.width == 4) && (r_power.width == 2 || r_power.width == 4);

    // kern2: 16-bit power and flow (stored < 2^16), LUT index < 2^28 fits the signed 32-bit gather index
#ifndef TEST_NOKERN2
    const bool use_kern2 = fast_ok && r_power.width == 2 && r_flow.width == 2;
#else
    const bool use_kern2 = false;
#endif
    (void)use_kern2;

    // ---- workers ----
    // Thread cap: the scan saturates memory bandwidth / L3 with ~12 threads on the target machine (16 cores,
    // 32 SMT threads); more threads only add spawn cost and stragglers (measured, see REPORT.md).
#ifndef THREAD_CAP
#define THREAD_CAP 12
#endif
    const int NT = (int)std::max<size_t>(1, std::min<size_t>(std::min<size_t>((size_t)T, THREAD_CAP),
                                                             std::max<size_t>(tasks.size(), n_pchunks)));
    std::vector<ThreadAcc> acc(NT);
    std::atomic<uint64_t> next_p{0}, done_p{0}, next_t{0};
    const uint8_t* state = (const uint8_t*)r_state.data;
    const int64_t pw_base = r_power.base, fl_base = r_flow.base;
    const size_t ntasks = tasks.size();

    std::function<void(int)> worker = [&](int tid) {
        ThreadAcc& A = acc[tid];
        A.cnt.assign(NG, 0); A.pw.assign(NG, 0); A.fl.assign(NG, 0);
        // phase 1: LUT build (chunks of pump rows; disjoint LUT entries since p_id is unique)
        uint64_t c;
        while ((c = next_p.fetch_add(1, std::memory_order_relaxed)) < n_pchunks) {
            build_chunk(c);
            done_p.fetch_add(1, std::memory_order_release);
        }
        while (done_p.load(std::memory_order_acquire) < n_pchunks) __builtin_ia32_pause();
        // phase 2: scan
        const size_t LS = (size_t)REP * NG + 1;
        std::vector<uint64_t> lc(LS), lp(LS), lf(LS);   // per-task stored-domain sums
        std::vector<int64_t> bp, bf, bk, bd;              // generic-path decode buffers
        std::vector<uint64_t> lw(4 * (size_t)GP);          // kern2 packed accumulators
        uint64_t t;
        while ((t = next_t.fetch_add(1, std::memory_order_relaxed)) < ntasks) {
            const Task tk = tasks[t];
            if (fast_ok) {
                uint64_t* C = lc.data() + (size_t)tk.month * REP * GP;
                uint64_t* PW = lp.data() + (size_t)tk.month * REP * GP;
                uint64_t* FL = lf.data() + (size_t)tk.month * REP * GP;
                std::fill(C, C + REP * GP, 0); std::fill(PW, PW + REP * GP, 0); std::fill(FL, FL + REP * GP, 0);
#ifdef HAVE_KERN2
                if (use_kern2) {
                    if (r_pump.width == 2)
                        kern2(state, (const uint16_t*)r_pump.data, (const uint16_t*)r_flow.data,
                              (const uint16_t*)r_power.data, lut_u8, pk_lo, tk.b, tk.e, SENT, GP, lw.data(), C, PW, FL);
                    else
                        kern2(state, (const uint32_t*)r_pump.data, (const uint16_t*)r_flow.data,
                              (const uint16_t*)r_power.data, lut_u8, pk_lo, tk.b, tk.e, SENT, GP, lw.data(), C, PW, FL);
                } else
#endif
                {
                auto with_pump = [&](auto pump) {
                    auto with_flow = [&](auto flow) {
                        if (r_power.width == 2)
                            kern(state, pump, flow, (const uint16_t*)r_power.data, lut_u8, pk_lo, tk.b, tk.e, SENT, GP, C, PW, FL);
                        else
                            kern(state, pump, flow, (const uint32_t*)r_power.data, lut_u8, pk_lo, tk.b, tk.e, SENT, GP, C, PW, FL);
                    };
                    if (r_flow.width == 2) with_flow((const uint16_t*)r_flow.data);
                    else with_flow((const uint32_t*)r_flow.data);
                };
                if (r_pump.width == 2) with_pump((const uint16_t*)r_pump.data);
                else with_pump((const uint32_t*)r_pump.data);
                }
                for (int k = 0; k < REP; k++)
                    for (uint32_t g = 0; g < G; g++) {
                        size_t y = (size_t)k * GP + g;
                        if (!C[y]) continue;
                        size_t x = (size_t)tk.month * GP + g;
                        A.cnt[x] += C[y];
                        A.pw[x] += (i128)PW[y] + (i128)pw_base * (i128)C[y];
                        A.fl[x] += (i128)FL[y] + (i128)fl_base * (i128)C[y];
                    }
                continue;
            }
            // generic path: decode to int64, any encoding/width, LUT or hash map, sorted or not
            std::fill(lc.begin(), lc.begin() + NG, 0); std::fill(lp.begin(), lp.begin() + NG, 0);
            std::fill(lf.begin(), lf.begin() + NG, 0);
            size_t n = (size_t)(tk.e - tk.b);
            bp.resize(n); bf.resize(n); bk.resize(n);
            r_power.decode(tk.b, tk.e, bp.data());
            r_flow.decode(tk.b, tk.e, bf.data());
            r_pump.decode(tk.b, tk.e, bk.data());
            if (tk.month == UINT32_MAX) { bd.resize(n); r_day.decode(tk.b, tk.e, bd.data()); }
            for (size_t j = 0; j < n; j++) {
                uint64_t i = tk.b + j;
                if (state[i] != RB) continue;
                uint32_t m;
                if (tk.month != UINT32_MAX) m = tk.month;
                else {
                    int64_t d = bd[j];
                    if (d < D0 || d >= D1) continue;
                    m = month_of_day[(size_t)(d - mday_lo)];
                }
                int64_t key = bk[j];
                uint32_t g;
                if (use_lut) {
                    size_t idx = (size_t)(key - r_pump.min);
                    g = lut8 ? lut_u8[idx] : lut_u32[idx];
                } else {
                    auto it = pump_map.find(key);
                    g = it == pump_map.end() ? SENT : it->second;
                }
                if (g == SENT) continue;   // FK without a parent: dropped by the inner join
                size_t x = (size_t)m * GP + g;
                lc[x]++; lp[x] += (uint64_t)(bp[j] - pw_base); lf[x] += (uint64_t)(bf[j] - fl_base);
            }
            for (uint32_t x = 0; x < NG; x++) {
                if (!lc[x]) continue;
                A.cnt[x] += lc[x];
                A.pw[x] += (i128)lp[x] + (i128)pw_base * (i128)lc[x];
                A.fl[x] += (i128)lf[x] + (i128)fl_base * (i128)lc[x];
            }
        }
    };

    // spawn lazily: stop adding threads once the scan tasks are all handed out
    Pool pool;
    pool.fn = &worker;
    pool.args.resize(NT);
    pool.tids.reserve(NT);
    if (NT > 1) {
        pool.stacks = (char*)mmap(nullptr, Pool::STACK * (size_t)NT, PROT_READ | PROT_WRITE,
                                  MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
        if (pool.stacks == MAP_FAILED) pool.stacks = nullptr;
    }
    for (int t = 1; t < NT; t++) {
        if (next_t.load(std::memory_order_relaxed) >= ntasks) break;
        pool.args[t] = {&pool, t};
        pthread_attr_t a;
        pthread_attr_init(&a);
        if (pool.stacks) pthread_attr_setstack(&a, pool.stacks + (size_t)t * Pool::STACK, Pool::STACK);
        pthread_t id;
        if (pthread_create(&id, &a, &Pool::body, &pool.args[t]) != 0) { pthread_attr_destroy(&a); break; }
        pthread_attr_destroy(&a);
        pool.tids.push_back(id);
    }
    worker(0);
    for (auto id : pool.tids) pthread_join(id, nullptr);
    const int used = 1 + (int)pool.tids.size();

    // ---- merge and output: ORDER BY region (rank order), year, month ----
    std::vector<uint64_t> cnt(NG, 0);
    std::vector<i128> pw(NG, 0), fl(NG, 0);
    for (int t = 0; t < used; t++) {
        const ThreadAcc& A = acc[t];
        for (uint32_t x = 0; x < NG; x++) { cnt[x] += A.cnt[x]; pw[x] += A.pw[x]; fl[x] += A.fl[x]; }
    }
    std::string out;
    out.reserve(64 * (size_t)NG);
    char buf[160];
    auto fmt128 = [](i128 v, char* o) -> char* {
        bool neg = v < 0;
        u128 u = neg ? (u128)0 - (u128)v : (u128)v;
        if (neg) *o++ = '-';
        char tmp[48]; int n = 0;
        do { tmp[n++] = char('0' + (int)(u % 10)); u /= 10; } while (u);
        while (n) *o++ = tmp[--n];
        return o;
    };
    for (uint32_t g = 0; g < G; g++)
        for (uint32_t m = 0; m < NM; m++) {
            size_t x = (size_t)m * GP + g;
            if (!cnt[x]) continue;
            out.append(reg_name[g].data(), reg_name[g].size());
            char* o = buf;
            *o++ = '|'; o = format_int(myear[m], o);
            *o++ = '|'; o = format_int(mmon[m], o);
            *o++ = '|'; o = format_int((int64_t)cnt[x], o);
            *o++ = '|'; o = fmt128(pw[x], o);
            *o++ = '|';
            // DuckDB avg(DECIMAL(p,2)): hugeint sum cast to long double / (count * 100)
            long double avg = (long double)fl[x] / ((long double)cnt[x] * 100.0L);
            // shortest round-trip spelling of the double (same digits as Python repr / DuckDB)
            o = std::to_chars(o, buf + sizeof buf, (double)avg).ptr;
            *o++ = '\n';
            out.append(buf, (size_t)(o - buf));
        }
    fwrite(out.data(), 1, out.size(), stdout);
    fflush(stdout);
    _exit(0);   // skip destructors / munmap; the kernel releases everything
}
