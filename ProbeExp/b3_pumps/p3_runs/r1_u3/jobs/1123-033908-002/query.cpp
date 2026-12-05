// U3: sites on two soil types: service spend since a day against anomalies (running but zero power).
// Usage: ./query <store_dir> <num_threads> <$1 date> <$2 soil> <$3 soil>
//
// Plan (see REPORT.md): site soil filter -> compact slot per selected site; then ONE parallel pass over work items
// [pump chunks: pump row -> site slot][reading chunks: r_state='R' AND r_power=0 via AVX-512 masks, hits counted per
// slot through r_pump (buffered until the pump map is complete)][service chunks: v_day >= $1, count and sum of v_cost
// per slot]; each worker merges its counters into the global ones when it finishes; keep sites present in both
// aggregates (inner joins), top 25.  Lean store opener (only the files used are mapped, no iostreams), static binary,
// threads capped by the data volume with pre-allocated stacks, one write per output stream, _exit.
#include "lean_store.h"
#include <immintrin.h>
#include <pthread.h>
#include <algorithm>
#include <atomic>
#include <cstdio>
#include <cstring>
#include <string>
#include <type_traits>
#include <unordered_map>
#include <vector>

using namespace lean;

#ifdef FORCE_GENERAL  // test builds only: take every general path even when the fact holds (2: hash pump map)
static constexpr int FG = FORCE_GENERAL;
#else
static constexpr int FG = 0;
#endif

static std::string g_err;  // stderr text, written once
static void path(const char* fact, bool fast) {
    g_err += "PATH ";
    g_err += fact;
    g_err += fast ? "=fast\n" : "=general\n";
}
static void write_all(int fd, const std::string& s) {
    size_t o = 0;
    while (o < s.size()) {
        ssize_t n = ::write(fd, s.data() + o, s.size() - o);
        if (n <= 0) break;
        o += (size_t)n;
    }
}

// CAST(s AS DATE) for 'YYYY-MM-DD' (optionally signed / longer year)
static int64_t parse_date(const char* s) {
    long long y; unsigned m, d; char c1, c2;
    if (sscanf(s, "%lld%c%u%c%u", &y, &c1, &m, &c2, &d) != 5 || c1 != '-' || c2 != '-' || m < 1 || m > 12 || d < 1 ||
        d > 31) {
        std::string e = std::string("bad date parameter: ") + s + "\n";
        write_all(2, e);
        _exit(2);
    }
    return days_from_civil(y, m, d);
}

static char* fmt_u128(unsigned __int128 u, char* o) {
    char tmp[48]; int n = 0;
    do { tmp[n++] = char('0' + (unsigned)(u % 10)); u /= 10; } while (u);
    while (n) *o++ = tmp[--n];
    return o;
}
static char* fmt_int(__int128 v, char* o) {
    unsigned __int128 u = v < 0 ? (unsigned __int128)0 - (unsigned __int128)v : (unsigned __int128)v;
    if (v < 0) *o++ = '-';
    return fmt_u128(u, o);
}
static char* fmt_cents(__int128 c, char* o) {  // cents -> [-]I.FF
    unsigned __int128 u = c < 0 ? (unsigned __int128)0 - (unsigned __int128)c : (unsigned __int128)c;
    if (c < 0) *o++ = '-';
    o = fmt_u128(u / 100, o);
    unsigned f = (unsigned)(u % 100);
    o[0] = '.'; o[1] = char('0' + f / 10); o[2] = char('0' + f % 10);
    return o + 3;
}

// ---------------- AVX-512 64-row equality masks for any stored width ----------------
static inline uint64_t eq64(const uint8_t* p, uint64_t v) {
    return _mm512_cmpeq_epi8_mask(_mm512_loadu_si512(p), _mm512_set1_epi8((char)v));
}
static inline uint64_t eq64(const uint16_t* p, uint64_t v) {
    const __m512i x = _mm512_set1_epi16((short)v);
    uint64_t a = _mm512_cmpeq_epi16_mask(_mm512_loadu_si512(p), x);
    uint64_t b = _mm512_cmpeq_epi16_mask(_mm512_loadu_si512(p + 32), x);
    return a | (b << 32);
}
static inline uint64_t eq64(const uint32_t* p, uint64_t v) {
    const __m512i x = _mm512_set1_epi32((int)v);
    uint64_t m = 0;
    for (int k = 0; k < 4; k++) m |= (uint64_t)_mm512_cmpeq_epi32_mask(_mm512_loadu_si512(p + 16 * k), x) << (16 * k);
    return m;
}
static inline uint64_t eq64(const uint64_t* p, uint64_t v) {
    const __m512i x = _mm512_set1_epi64((long long)v);
    uint64_t m = 0;
    for (int k = 0; k < 8; k++) m |= (uint64_t)_mm512_cmpeq_epi64_mask(_mm512_loadu_si512(p + 8 * k), x) << (8 * k);
    return m;
}

// key value -> int32 slot (-1 = no such key / not selected)
struct KeyMap {
    int64_t off = 0;                // direct: index = value - off
    std::vector<int32_t> arr;
    std::unordered_map<int64_t, int32_t> hm;
    bool use_hash = false;
    int32_t lookup(int64_t v) const {
        if (!use_hash) {
            uint64_t i = (uint64_t)(v - off);
            return i < arr.size() ? arr[i] : -1;
        }
        auto it = hm.find(v);
        return it == hm.end() ? -1 : it->second;
    }
};

// ---------------- shared state for the workers ----------------
static constexpr uint64_t CH = 32768;                   // reading/service rows per work item
static constexpr uint64_t PCH = 16384;                  // pump rows per work item (parallel pump -> slot build)
static constexpr uint64_t PEND = 1u << 16;              // per-thread buffer of reading hits awaiting the pump map
static constexpr uint64_t BYTES_PER_THREAD = 3u << 20;  // thread cap: one thread per ~3 MB of column data touched
static constexpr size_t STACK = 1u << 18;               // worker stack (pre-allocated; the workers use a few KB)

struct Ctx {
    const Column *r_pump, *r_power, *r_state, *v_pump, *v_day, *v_cost, *p_site;
    uint64_t Rrows, Vrows, Prows;
    size_t K;
    // site key -> slot (for p_site values)
    bool site_direct;
    int64_t site_off;
    const int32_t* slot_of_site;
    uint64_t Srows;
    const KeyMap* site_map;
    // pump key -> slot
    bool pump_direct;          // direct array (else hash map)
    const KeyMap* pump_map;
    int64_t pump_off;
    int32_t* pslot;
    uint64_t pslot_n;
    // predicates
    bool state_codes;
    int64_t state_code, pz, since;
    bool since_all;
    // work items: [pump chunks][reading chunks][service chunks]
    uint64_t nPc, nRc, nVc, nwork;
    std::atomic<uint64_t> next{0};
    std::atomic<uint64_t> pump_done{0};
    std::atomic<int> done{0};
    std::atomic_flag lock = ATOMIC_FLAG_INIT;
    // memory: global accumulators + per-thread regions (fresh anonymous pages are zero)
    unsigned __int128* g_cost;
    uint64_t *g_anom, *g_nsvc;
    char* tl_base;
    size_t tl_stride;
};
static Ctx C;

static inline int32_t site_slot(int64_t key) {
    if (C.site_direct) {
        uint64_t i = (uint64_t)(key - C.site_off);
        return i < C.Srows ? C.slot_of_site[i] : -1;
    }
    return C.site_map->lookup(key);
}
static inline int32_t pump_slot(int64_t key) {
    if (C.pump_direct) {
        uint64_t i = (uint64_t)(key - C.pump_off);
        return i < C.pslot_n ? C.pslot[i] : -1;
    }
    return C.pump_map->lookup(key);
}

// pump rows [b,e) -> pslot (fast path: p_id dense, so pslot is indexed by pump row)
static void do_pumps(uint64_t b, uint64_t e) {
    const Column& ps = *C.p_site;
    ps.visit([&](auto p) {
        if (C.site_direct) {
            const int64_t adj = ps.base - C.site_off;
            for (uint64_t i = b; i < e; i++) {
                uint64_t k = (uint64_t)((int64_t)p[i] + adj);
                C.pslot[i] = k < C.Srows ? C.slot_of_site[k] : -1;
            }
        } else {
            for (uint64_t i = b; i < e; i++) C.pslot[i] = C.site_map->lookup(ps.base + (int64_t)p[i]);
        }
    });
}

// reading rows [b,e): offsets of rows with r_state = 'R' AND r_power = 0 into sel; returns the count
static uint32_t reading_hits(uint64_t b, uint64_t e, uint32_t* sel) {
    const Column& rp = *C.r_power;
    if (rp.zmap && rp.block_rows) {  // zone maps (exact per block): skip if power == 0 impossible in all blocks
        bool any = false;
        for (uint64_t blk = b / rp.block_rows; blk <= (e - 1) / rp.block_rows; blk++)
            any |= (rp.zmin(blk) <= 0 && rp.zmax(blk) >= 0);
        if (!any) return 0;
    }
    uint32_t n = 0;
    if (!C.state_codes) {  // general: per-row string comparison
        const Column& rs = *C.r_state;
        rp.visit([&](auto pw) {
            for (uint64_t i = b; i < e; i++)
                if ((int64_t)pw[i] == C.pz && rs.str(i) == "R") sel[n++] = (uint32_t)(i - b);
        });
        return n;
    }
    C.r_state->visit_codes([&](auto stc) {
        rp.visit([&](auto pw) {
            uint64_t i = b;
            if constexpr (!std::is_same_v<decltype(pw), SeqAcc>) {
                const uint64_t sv = (uint64_t)C.state_code, zv = (uint64_t)C.pz;
                for (; i + 64 <= e; i += 64) {
                    uint64_t m = eq64(stc + i, sv) & eq64(pw + i, zv);
                    while (m) { sel[n++] = (uint32_t)(i - b + __builtin_ctzll(m)); m &= m - 1; }
                }
            }
            for (; i < e; i++)
                if ((int64_t)stc[i] == C.state_code && (int64_t)pw[i] == C.pz) sel[n++] = (uint32_t)(i - b);
        });
    });
    return n;
}

// count hits (row(j) for j < n) per site slot through r_pump -> pump map
template <class RowF> static void count_hits(uint32_t n, RowF row, uint64_t* cnt) {
    const Column& rq = *C.r_pump;
    rq.visit([&](auto pp) {
        if (C.pump_direct) {
            const int64_t adj = rq.base - C.pump_off;
            for (uint32_t j = 0; j < n; j++) {
                uint64_t idx = (uint64_t)((int64_t)pp[row(j)] + adj);
                if (idx < C.pslot_n) { int32_t s = C.pslot[idx]; if (s >= 0) cnt[s]++; }
            }
        } else {
            for (uint32_t j = 0; j < n; j++) {
                int32_t s = C.pump_map->lookup(rq.base + (int64_t)pp[row(j)]);
                if (s >= 0) cnt[s]++;
            }
        }
    });
}

static void do_service(uint64_t b, uint64_t e, uint64_t* nsvc, unsigned __int128* cost, uint32_t* sel, int32_t* slot) {
    const Column& vd = *C.v_day;
    if (!C.since_all && vd.zmap && vd.block_rows) {
        bool any = false;
        for (uint64_t blk = b / vd.block_rows; blk <= (e - 1) / vd.block_rows; blk++) any |= vd.zmax(blk) >= C.since;
        if (!any) return;
    }
    uint32_t n = 0;
    if (C.since_all) {
        for (uint64_t i = b; i < e; i++) sel[n++] = (uint32_t)(i - b);
    } else {
        const int64_t th = C.since - vd.base;  // stored >= th  (since in (min, max] here)
        vd.visit([&](auto d) {
            for (uint64_t i = b; i < e; i++) { sel[n] = (uint32_t)(i - b); n += ((int64_t)d[i] >= th); }
        });
    }
    if (!n) return;
    uint32_t m = 0;  // keep rows whose pump belongs to a selected site
    const Column& vp = *C.v_pump;
    vp.visit([&](auto p) {
        for (uint32_t j = 0; j < n; j++) {
            int32_t s = pump_slot(vp.base + (int64_t)p[b + sel[j]]);
            sel[m] = sel[j]; slot[m] = s; m += (s >= 0);
        }
    });
    if (!m) return;
    const Column& vc = *C.v_cost;
    vc.visit([&](auto c) {
        for (uint32_t j = 0; j < m; j++) {
            int32_t s = slot[j];
            nsvc[s]++;
            cost[s] += (uint64_t)c[b + sel[j]];
        }
    });
}

static void wait_pump_map() {
    while (C.pump_done.load(std::memory_order_acquire) < C.nPc) _mm_pause();
}

static void worker(int tid) {
    const size_t K = C.K;
    char* mem = C.tl_base + (size_t)tid * C.tl_stride;  // zero pages
    unsigned __int128* cost = (unsigned __int128*)mem;
    uint64_t* anom = (uint64_t*)(cost + K);
    uint64_t* nsvc = anom + K;
    uint32_t* sel = (uint32_t*)(nsvc + K);
    int32_t* slot = (int32_t*)(sel + CH);
    uint64_t* pend = (uint64_t*)(slot + CH);
    uint64_t npend = 0;
    bool ready = C.nPc == 0;
    auto flush = [&]() {
        count_hits((uint32_t)npend, [&](uint32_t j) { return pend[j]; }, anom);
        npend = 0;
    };
    uint64_t w;
    while ((w = C.next.fetch_add(1, std::memory_order_relaxed)) < C.nwork) {
        if (w < C.nPc) {
            do_pumps(w * PCH, std::min(C.Prows, (w + 1) * PCH));
            C.pump_done.fetch_add(1, std::memory_order_release);
            continue;
        }
        w -= C.nPc;
        if (w < C.nRc) {
            const uint64_t b = w * CH;
            uint32_t n = reading_hits(b, std::min(C.Rrows, b + CH), sel);
            if (!n) continue;
            if (!ready) ready = C.pump_done.load(std::memory_order_acquire) >= C.nPc;
            if (!ready && npend + n > PEND) { wait_pump_map(); ready = true; }
            if (ready) {
                if (npend) flush();
                count_hits(n, [&](uint32_t j) { return b + sel[j]; }, anom);
            } else {
                for (uint32_t j = 0; j < n; j++) pend[npend++] = b + sel[j];
            }
        } else {
            if (!ready) { wait_pump_map(); ready = true; }
            if (npend) flush();
            const uint64_t c = w - C.nRc;
            do_service(c * CH, std::min(C.Vrows, (c + 1) * CH), nsvc, cost, sel, slot);
        }
    }
    if (npend) { wait_pump_map(); flush(); }
    // merge into the global accumulators (threads finish at different times, so this mostly overlaps)
    while (C.lock.test_and_set(std::memory_order_acquire)) _mm_pause();
    for (size_t k = 0; k < K; k++) { C.g_anom[k] += anom[k]; C.g_nsvc[k] += nsvc[k]; C.g_cost[k] += cost[k]; }
    C.lock.clear(std::memory_order_release);
    C.done.fetch_add(1, std::memory_order_release);
}
static void* thread_main(void* arg) {
    worker((int)(intptr_t)arg);
    return nullptr;
}

int main(int argc, char** argv) {
    if (argc != 6) {
        write_all(2, "usage: query <store_dir> <num_threads> <date> <soil1> <soil2>\n");
        return 2;
    }
    const std::string dir = argv[1];
    int T = std::max(1, atoi(argv[2]));
    const int64_t since = parse_date(argv[3]);
    const std::string soil1 = argv[4], soil2 = argv[5];

    Store st;
    st.open(dir);
    Table &S = st.table("site"), &P = st.table("pump"), &R = st.table("reading"), &V = st.table("service");
    Column &s_id = S.col("s_id"), &s_name = S.col("s_name"), &s_soil = S.col("s_soil");
    Column &p_id = P.col("p_id"), &p_site = P.col("p_site");
    Column &r_pump = R.col("r_pump"), &r_power = R.col("r_power"), &r_state = R.col("r_state");
    Column &v_pump = V.col("v_pump"), &v_day = V.col("v_day"), &v_cost = V.col("v_cost");

    // ---------------- sites: soil filter -> compact slot ----------------
    std::vector<uint32_t> sel_rows;  // slot -> site row
    std::vector<int32_t> slot_of_site(S.rows, -1);
    {
        const bool fast = !FG && s_soil.enc == Enc::Char1;
        path("s_soil_char1", fast);
        if (S.rows) st.map(s_soil, DATA | STRINGS);
        bool byte_ok[256] = {false};
        if (soil1.size() == 1) byte_ok[(uint8_t)soil1[0]] = true;
        if (soil2.size() == 1) byte_ok[(uint8_t)soil2[0]] = true;
        for (uint64_t i = 0; i < S.rows; i++) {
            bool ok;
            if (fast) ok = byte_ok[((const uint8_t*)s_soil.data)[i]];
            else { std::string_view v = s_soil.str(i); ok = (v == soil1 || v == soil2); }
            if (ok) { slot_of_site[i] = (int32_t)sel_rows.size(); sel_rows.push_back((uint32_t)i); }
        }
    }
    const size_t K = sel_rows.size();

    std::string out;
    if (K > 0 && R.rows > 0 && V.rows > 0) {
        // ---------------- site key -> slot ----------------
        KeyMap site_map;
        {
            const bool fast = !FG && s_id.dense;
            path("s_id_dense", fast);
            if (fast) { site_map.off = s_id.base; site_map.arr = slot_of_site; }
            else {
                st.map(s_id, DATA);
                site_map.use_hash = true;
                site_map.hm.reserve(K * 2);
                for (uint64_t i = 0; i < S.rows; i++)
                    if (slot_of_site[i] >= 0) site_map.hm.emplace(s_id.get(i), slot_of_site[i]);
            }
        }
        // ---------------- pump key -> site slot (dense: built in parallel by the workers) ----------------
        KeyMap pump_map;
        const bool pump_fast = !FG && p_id.dense;
        path("p_id_dense", pump_fast);
        st.map(p_site, DATA);
        if (!pump_fast) {
            st.map(p_id, DATA);
            std::vector<int32_t> slot_of_pump(P.rows);
            p_site.visit([&](auto ps) {
                for (uint64_t i = 0; i < P.rows; i++) slot_of_pump[i] = site_map.lookup(p_site.base + (int64_t)ps[i]);
            });
            if (FG != 2 && P.rows > 0 && (uint64_t)(p_id.max - p_id.min) < (1ull << 26)) {
                pump_map.off = p_id.min;
                pump_map.arr.assign((size_t)(p_id.max - p_id.min + 1), -1);
                for (uint64_t i = 0; i < P.rows; i++) pump_map.arr[p_id.get(i) - p_id.min] = slot_of_pump[i];
            } else {
                pump_map.use_hash = true;
                for (uint64_t i = 0; i < P.rows; i++)
                    if (slot_of_pump[i] >= 0) pump_map.hm.emplace(p_id.get(i), slot_of_pump[i]);
            }
        }

        // ---------------- reading predicate: r_state = 'R' AND r_power = 0 ----------------
        const bool state_codes = !FG && (r_state.enc == Enc::Char1 || r_state.enc == Enc::Dict);
        path("r_state_codes", state_codes);
        int64_t state_code = -1;
        if (r_state.enc == Enc::Char1) {
            st.map(r_state, DATA | COUNTS);
            state_code = (!r_state.counts || r_state.counts['R']) ? 'R' : -1;
        } else if (r_state.enc == Enc::Dict) {
            st.map(r_state, DATA | STRINGS);
            state_code = r_state.find_code("R");
        } else {
            st.map(r_state, DATA | STRINGS);
        }
        const bool anom_possible = r_power.min <= 0 && r_power.max >= 0 && (!state_codes || state_code >= 0);
        const bool svc_possible = v_day.max >= since;

        if (anom_possible && svc_possible) {  // both inner joins can be non-empty
            st.map(r_power, DATA | ZMAP);
            st.map(r_pump, DATA);
            st.map(v_day, DATA | ZMAP);
            st.map(v_pump, DATA);
            st.map(v_cost, DATA);

            C.r_pump = &r_pump; C.r_power = &r_power; C.r_state = &r_state;
            C.v_pump = &v_pump; C.v_day = &v_day; C.v_cost = &v_cost; C.p_site = &p_site;
            C.Rrows = R.rows; C.Vrows = V.rows; C.Prows = P.rows; C.K = K;
            C.site_direct = !site_map.use_hash; C.site_off = site_map.off; C.site_map = &site_map;
            C.slot_of_site = site_map.arr.data(); C.Srows = site_map.arr.size();
            C.state_codes = state_codes;
            C.state_code = state_code;
            C.pz = 0 - r_power.base;  // stored value of power == 0 (0 in [min,max] here)
            C.since = since;
            C.since_all = since <= v_day.min;
            C.nPc = pump_fast ? (P.rows + PCH - 1) / PCH : 0;
            C.nRc = (R.rows + CH - 1) / CH;
            C.nVc = (V.rows + CH - 1) / CH;
            C.nwork = C.nPc + C.nRc + C.nVc;

            // thread count: at most T, at most one per ~BYTES_PER_THREAD of data touched, at most one per work item
            auto w = [](const Column& c) -> uint64_t { return c.enc == Enc::Seq ? 0 : (uint64_t)c.width; };
            const uint64_t bytes = R.rows * (w(r_state) + w(r_power) + w(r_pump)) +
                                   V.rows * (w(v_day) + w(v_pump) + w(v_cost)) + P.rows * (w(p_site) + 4);
            uint64_t cap = std::max<uint64_t>(1, bytes / BYTES_PER_THREAD);
            const int Tn = (int)std::min<uint64_t>({(uint64_t)T, cap, C.nwork});

            // one anonymous arena: pump slots | global accumulators | per-thread regions | thread stacks
            auto up = [](size_t x) { return (x + 4095) & ~(size_t)4095; };
            const size_t pslot_bytes = pump_fast ? up(P.rows * 4) : 0;
            const size_t glob_bytes = up(K * 32);
            C.tl_stride = up(K * 32 + CH * 8 + PEND * 8);
            const size_t stacks = Tn > 1 ? (size_t)(Tn - 1) * STACK : 0;
            const size_t total = pslot_bytes + glob_bytes + (size_t)Tn * C.tl_stride + stacks;
            char* arena = (char*)mmap(nullptr, total, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE,
                                      -1, 0);
            if (arena == MAP_FAILED) { write_all(2, "mmap failed\n"); _exit(2); }
            if (pump_fast) {
                C.pump_direct = true; C.pump_off = p_id.base; C.pslot = (int32_t*)arena; C.pslot_n = P.rows;
            } else {
                C.pump_direct = !pump_map.use_hash; C.pump_off = pump_map.off;
                C.pslot = pump_map.arr.data(); C.pslot_n = pump_map.arr.size();
            }
            C.pump_map = &pump_map;
            C.g_cost = (unsigned __int128*)(arena + pslot_bytes);
            C.g_anom = (uint64_t*)(C.g_cost + K);
            C.g_nsvc = C.g_anom + K;
            C.tl_base = arena + pslot_bytes + glob_bytes;
            char* stack_base = C.tl_base + (size_t)Tn * C.tl_stride;

            int spawned = 0;
            for (int t = 1; t < Tn; t++) {
                // stop spawning once the remaining work is small compared with the threads already running
                uint64_t nx = C.next.load(std::memory_order_relaxed);
                if (nx + 2 * (uint64_t)t >= C.nwork) break;
                pthread_attr_t at;
                pthread_attr_init(&at);
                pthread_attr_setstack(&at, stack_base + (size_t)(t - 1) * STACK, STACK);
                pthread_attr_setdetachstate(&at, PTHREAD_CREATE_DETACHED);
                pthread_t id;
                int rc = pthread_create(&id, &at, thread_main, (void*)(intptr_t)t);
                pthread_attr_destroy(&at);
                if (rc != 0) break;
                spawned++;
            }
            // columns needed only for the output: map them while the workers run
            if (s_id.enc != Enc::Seq) st.map(s_id, DATA);
            st.map(s_name, DATA | STRINGS);
            worker(0);
            while (C.done.load(std::memory_order_acquire) < spawned + 1) _mm_pause();

            // ---------------- merge, filter (inner joins), order, limit ----------------
            // top 25 by (n_anom desc, cost desc, s_id asc) among sites present in both aggregates (inner joins)
            struct Row { int64_t id; uint64_t nsvc; __int128 cost; uint64_t nanom; uint32_t srow; };
            auto before = [](const Row& x, const Row& y) {
                if (x.nanom != y.nanom) return x.nanom > y.nanom;
                if (x.cost != y.cost) return x.cost > y.cost;
                return x.id < y.id;
            };
            constexpr size_t LIM = 25;
            Row top[LIM + 1];
            size_t L = 0;
            for (size_t k = 0; k < K; k++) {
                const uint64_t an = C.g_anom[k], ns = C.g_nsvc[k];
                if (an == 0 || ns == 0) continue;
                Row r{s_id.get(sel_rows[k]), ns, (__int128)C.g_cost[k] + (__int128)v_cost.base * (__int128)ns, an,
                      sel_rows[k]};
                if (L == LIM && !before(r, top[LIM - 1])) continue;
                size_t p = L < LIM ? L++ : LIM - 1;  // insertion into the sorted top list
                while (p > 0 && before(r, top[p - 1])) { top[p] = top[p - 1]; p--; }
                top[p] = r;
            }
            char buf[96];
            for (size_t i = 0; i < L; i++) {
                const Row& r = top[i];
                out.append(buf, fmt_int(r.id, buf) - buf); out += '|';
                out += s_name.str(r.srow); out += '|';
                out.append(buf, fmt_int((__int128)r.nsvc, buf) - buf); out += '|';
                out.append(buf, fmt_cents(r.cost, buf) - buf); out += '|';
                out.append(buf, fmt_int((__int128)r.nanom, buf) - buf); out += '\n';
            }
        }
    }
    write_all(1, out);
    write_all(2, g_err);
    _exit(0);
}
