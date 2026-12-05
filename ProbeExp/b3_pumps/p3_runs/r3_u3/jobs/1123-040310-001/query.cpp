// U3: sites on two soil types: service spend since a day against anomalies (running but zero power).
// ./query <store_dir> <num_threads> <$1 date> <$2 soil> <$3 soil>
#include "/path/to/AgentDB/ProbeExp/b3_pumps/published/store.h"
#include <immintrin.h>
#include <sys/mman.h>
#include <algorithm>
#include <atomic>
#include <cstdio>
#include <cstring>
#include <thread>
#include <type_traits>
#include <unordered_map>
#include <vector>

using namespace agentdb;
typedef __int128 i128;

// ------------------------------------------------------------------------------------------------
// key value -> int32 payload (-1 = absent / not selected)
// mode 0: direct array indexed by (key - lo); mode 1: hash map.
// ------------------------------------------------------------------------------------------------
struct KeyMap {
    int mode = 0;
    int64_t lo = 0;
    std::vector<int32_t> arr;
    std::unordered_map<int64_t, int32_t> h;
    int32_t get(int64_t k) const {
        if (mode == 0) {
            uint64_t o = (uint64_t)(k - lo);
            return o < arr.size() ? arr[o] : -1;
        }
        auto it = h.find(k);
        return it == h.end() ? -1 : it->second;
    }
};

// Range of a key column small enough for a direct array (non-dense general path)?
static bool small_range(const Column& c) {
    if (c.rows == 0) return true;
    uint64_t range = (uint64_t)(c.max - c.min) + 1;
    return c.max >= c.min && range <= std::max<uint64_t>(4 * c.rows, 1u << 20) && range <= (1ull << 28);
}

// ------------------------------------------------------------------------------------------------
// 64-element equality masks (AVX-512BW)
// ------------------------------------------------------------------------------------------------
#if defined(__AVX512BW__)
static inline uint64_t eqmask64(const uint8_t* p, uint8_t v) {
    return _mm512_cmpeq_epi8_mask(_mm512_loadu_si512((const void*)p), _mm512_set1_epi8((char)v));
}
static inline uint64_t eqmask64(const uint16_t* p, uint16_t v) {
    __m512i s = _mm512_set1_epi16((short)v);
    uint64_t a = _mm512_cmpeq_epi16_mask(_mm512_loadu_si512((const void*)p), s);
    uint64_t b = _mm512_cmpeq_epi16_mask(_mm512_loadu_si512((const void*)(p + 32)), s);
    return a | (b << 32);
}
static inline uint64_t eqmask64(const uint32_t* p, uint32_t v) {
    __m512i s = _mm512_set1_epi32((int)v);
    uint64_t m = 0;
    for (int k = 0; k < 4; k++)
        m |= (uint64_t)_mm512_cmpeq_epi32_mask(_mm512_loadu_si512((const void*)(p + 16 * k)), s) << (16 * k);
    return m;
}
static inline uint64_t eqmask64(const uint64_t* p, uint64_t v) {
    __m512i s = _mm512_set1_epi64((long long)v);
    uint64_t m = 0;
    for (int k = 0; k < 8; k++)
        m |= (uint64_t)_mm512_cmpeq_epi64_mask(_mm512_loadu_si512((const void*)(p + 8 * k)), s) << (8 * k);
    return m;
}
#else
template <class T> static inline uint64_t eqmask64(const T* p, T v) {
    uint64_t m = 0;
    for (int j = 0; j < 64; j++) m |= (uint64_t)(p[j] == v) << j;
    return m;
}
#endif

// ------------------------------------------------------------------------------------------------
static int64_t parse_date(const char* s) {
    // YYYY-MM-DD (DuckDB CAST to DATE); domain values are always this shape
    size_t n = strlen(s);
    if (n != 10 || s[4] != '-' || s[7] != '-') {
        fprintf(stderr, "bad date parameter: %s\n", s);
        exit(2);
    }
    return date(s);
}

static char* format_i128(i128 v, char* o) {
    unsigned __int128 u = v < 0 ? (unsigned __int128)0 - (unsigned __int128)v : (unsigned __int128)v;
    if (v < 0) *o++ = '-';
    char tmp[48];
    int n = 0;
    do { tmp[n++] = char('0' + (int)(u % 10)); u /= 10; } while (u);
    while (n) *o++ = tmp[--n];
    return o;
}
static char* format_dec128(i128 cents, char* o) {
    unsigned __int128 u = cents < 0 ? (unsigned __int128)0 - (unsigned __int128)cents : (unsigned __int128)cents;
    if (cents < 0) *o++ = '-';
    o = format_i128((i128)(u / 100), o);
    unsigned f = (unsigned)(u % 100);
    o[0] = '.'; o[1] = char('0' + f / 10); o[2] = char('0' + f % 10);
    return o + 3;
}

struct Acc {                    // per-thread aggregates, indexed by selected-site index
    std::vector<uint64_t> nserv, nanom;
    std::vector<i128> cost;     // sum of stored v_cost (base added at merge)
};

int main(int argc, char** argv) {
    if (argc < 6) {
        fprintf(stderr, "usage: %s <store_dir> <num_threads> <since_date> <soil1> <soil2>\n", argv[0]);
        return 2;
    }
    int T = std::max(1, atoi(argv[2]));
    const int64_t d1 = parse_date(argv[3]);
    const std::string soil_a = argv[4], soil_b = argv[5];

    Store st = Store::open(argv[1]);
    const Table &S = st.table("site"), &P = st.table("pump"), &R = st.table("reading"), &V = st.table("service");
    const Column &s_id = S.col("s_id"), &s_name = S.col("s_name"), &s_soil = S.col("s_soil");
    const Column &p_id = P.col("p_id"), &p_site = P.col("p_site");
    const Column &r_pump = R.col("r_pump"), &r_power = R.col("r_power"), &r_state = R.col("r_state");
    const Column &v_pump = V.col("v_pump"), &v_day = V.col("v_day"), &v_cost = V.col("v_cost");

    // Facts that decide the join paths (printed once per run).
    const bool site_dense = s_id.dense && s_id.enc == Enc::Seq;
    const bool pump_dense = p_id.dense && p_id.enc == Enc::Seq;
    const bool scan_simd = r_power.enc == Enc::For && (r_state.enc == Enc::Char1 || r_state.enc == Enc::Dict);
    fprintf(stderr, "PATH s_id_dense=%s\n", site_dense ? "fast" : "general");
    fprintf(stderr, "PATH p_id_dense=%s\n", pump_dense ? "fast" : "general");
    fprintf(stderr, "PATH r_scan_simd=%s\n", scan_simd ? "fast" : "general");

    // ---------------- cheap emptiness tests from exact store facts ----------------
    // Anomalies need r_power == 0 and r_state == 'R'; services need v_day >= d1.
    bool empty = false;
    if (R.rows == 0 || V.rows == 0 || S.rows == 0) empty = true;
    if (!empty && (r_power.min > 0 || r_power.max < 0)) empty = true;
    if (!empty && v_day.max < d1) empty = true;
    int64_t state_code = -1;   // code / byte of 'R' in r_state (Char1 or Dict)
    if (!empty) {
        if (r_state.enc == Enc::Char1) {
            state_code = 'R';
            if (r_state.counts && r_state.counts[(uint8_t)'R'] == 0) empty = true;
        } else if (r_state.enc == Enc::Dict) {
            state_code = r_state.find_code("R");
            if (state_code < 0) empty = true;
        }
    }

    // ---------------- selected sites ----------------
    // sel_rows[k] = site row of selected index k; site_sel[row] = k or -1
    std::vector<uint32_t> sel_rows;
    std::vector<int32_t> site_sel;
    if (!empty) {
        site_sel.assign(S.rows, -1);
        if (s_soil.enc == Enc::Char1) {
            bool want[256] = {false};
            if (soil_a.size() == 1) want[(uint8_t)soil_a[0]] = true;
            if (soil_b.size() == 1) want[(uint8_t)soil_b[0]] = true;
            uint64_t tot = 0;
            for (int b = 0; b < 256; b++) if (want[b] && s_soil.counts) tot += s_soil.counts[b];
            if (s_soil.counts && tot == 0) empty = true;
            else {
                const uint8_t* sb = (const uint8_t*)s_soil.data;
                for (uint64_t i = 0; i < S.rows; i++)
                    if (want[sb[i]]) { site_sel[i] = (int32_t)sel_rows.size(); sel_rows.push_back((uint32_t)i); }
            }
        } else {
            for (uint64_t i = 0; i < S.rows; i++) {
                std::string_view v = s_soil.str(i);
                if (v == soil_a || v == soil_b) { site_sel[i] = (int32_t)sel_rows.size(); sel_rows.push_back((uint32_t)i); }
            }
        }
        if (sel_rows.empty()) empty = true;
    }
    if (empty) return 0;
    const size_t nsel = sel_rows.size();

    // ---------------- site key -> selected index ----------------
    KeyMap smap;
    if (site_dense) {
        smap.mode = 0; smap.lo = s_id.base; smap.arr = site_sel;
    } else if (small_range(s_id)) {
        smap.mode = 0; smap.lo = s_id.min; smap.arr.assign((size_t)(s_id.max - s_id.min + 1), -1);
        for (uint64_t i = 0; i < S.rows; i++) smap.arr[(size_t)(s_id.get(i) - s_id.min)] = site_sel[i];
    } else {
        smap.mode = 1; smap.h.reserve(S.rows * 2);
        for (uint64_t i = 0; i < S.rows; i++) smap.h.emplace(s_id.get(i), site_sel[i]);
    }

    // ---------------- pump key -> selected site index ----------------
    // pmap.arr indexed by (pump key - pmap.lo) when mode 0
    KeyMap pmap;
    bool pmap_parallel = false;
    if (pump_dense) {
        pmap.mode = 0; pmap.lo = p_id.base; pmap.arr.resize(P.rows);
        pmap_parallel = true;
    } else if (small_range(p_id)) {
        pmap.mode = 0; pmap.lo = p_id.min; pmap.arr.assign(P.rows ? (size_t)(p_id.max - p_id.min + 1) : 0, -1);
        pmap_parallel = true;
    } else {
        pmap.mode = 1; pmap.h.reserve(P.rows * 2);
        for (uint64_t i = 0; i < P.rows; i++) pmap.h.emplace(p_id.get(i), smap.get(p_site.get(i)));
    }

    // Limit threads so per-thread accumulators stay bounded (~1 GB total).
    {
        size_t per = nsel * (8 + 8 + 16) + 4096;
        size_t maxT = std::max<size_t>(1, ((size_t)1 << 30) / per);
        if ((size_t)T > maxT) T = (int)maxT;
    }

    // ---------------- work items ----------------
    const uint64_t PCH = 16384;                                  // pump-map chunk rows
    const uint64_t n_pchunks = pmap_parallel ? (P.rows + PCH - 1) / PCH : 0;
    const uint64_t RCH = 16384;                                  // reading chunk rows (divides 65536)
    const uint64_t rbr = R.block_rows ? R.block_rows : 65536;
    const uint64_t VCH = 65536;
    const uint64_t n_rchunks = (R.rows + RCH - 1) / RCH;
    const uint64_t n_vchunks = (V.rows + VCH - 1) / VCH;
    const uint64_t n_items = n_vchunks + n_rchunks;

    // stored-domain constants
    const uint64_t pz = (uint64_t)(0 - r_power.base);             // stored value of power 0 (in range, checked)
    const int64_t vday_thr = d1 <= v_day.min ? v_day.min : d1;
    const uint64_t vthr = (uint64_t)(vday_thr - v_day.base);       // v_day stored >= vthr
    const bool all_days = d1 <= v_day.min;

    std::vector<Acc> acc(T);
    std::atomic<uint64_t> next_p{0}, next_w{0};
    std::atomic<int> p_done{0};

    auto fill_pumps = [&](uint64_t b, uint64_t e) {
        int32_t* out = pmap.arr.data();
        p_site.visit([&](auto ps) {
            const int64_t pb = p_site.base;
            if (pump_dense) {
                for (uint64_t i = b; i < e; i++) out[i] = smap.get(pb + (int64_t)ps[i]);
            } else {
                for (uint64_t i = b; i < e; i++) out[(size_t)(p_id.get(i) - pmap.lo)] = smap.get(pb + (int64_t)ps[i]);
            }
        });
    };

    auto pump_lookup_dense_ptr = [&]() { return pmap.arr.data(); };

    auto scan_service = [&](uint64_t b, uint64_t e, Acc& a) {
        // zone map: skip a 65536-block chunk whose max day < d1
        if (!all_days) {
            uint64_t blk = b / (V.block_rows ? V.block_rows : 65536);
            if (VCH == V.block_rows && v_day.zmax(blk) < d1) return;
        }
        uint64_t* ns = a.nserv.data();
        i128* cs = a.cost.data();
        v_day.visit([&](auto day) {
            v_pump.visit([&](auto vp) {
                v_cost.visit([&](auto vc) {
                    if (pmap.mode == 0) {
                        const int32_t* pm = pump_lookup_dense_ptr();
                        const int64_t off = v_pump.base - pmap.lo;
                        const uint64_t psz = pmap.arr.size();
                        for (uint64_t i = b; i < e; i++) {
                            if ((uint64_t)day[i] < vthr) continue;
                            uint64_t pi = (uint64_t)(off + (int64_t)vp[i]);
                            if (pi >= psz) continue;   // cannot happen (FK), defensive
                            int32_t k = pm[pi];
                            if (k < 0) continue;
                            ns[k]++;
                            cs[k] += (i128)(uint64_t)vc[i];
                        }
                    } else {
                        for (uint64_t i = b; i < e; i++) {
                            if ((uint64_t)day[i] < vthr) continue;
                            int32_t k = pmap.get(v_pump.base + (int64_t)vp[i]);
                            if (k < 0) continue;
                            ns[k]++;
                            cs[k] += (i128)(uint64_t)vc[i];
                        }
                    }
                });
            });
        });
    };

    auto scan_reading = [&](uint64_t b, uint64_t e, Acc& a) {
        uint64_t blk = b / rbr;
        if (r_power.zmin(blk) > 0 || r_power.zmax(blk) < 0) return;   // no power==0 in this block
        uint64_t* na = a.nanom.data();
        if (scan_simd) {
            r_power.visit([&](auto pw) {
                using PT = std::remove_cv_t<std::remove_pointer_t<decltype(pw)>>;
                if constexpr (std::is_pointer_v<decltype(pw)>) {
                    r_state.visit_codes([&](auto sc) {
                        using ST = std::remove_cv_t<std::remove_pointer_t<decltype(sc)>>;
                        r_pump.visit([&](auto rp) {
                            const PT pzv = (PT)pz;
                            const ST scv = (ST)state_code;
                            const int64_t pbase = r_pump.base;
                            auto hit = [&](uint64_t i) {
                                int32_t k;
                                if (pmap.mode == 0) {
                                    uint64_t pi = (uint64_t)(pbase - pmap.lo + (int64_t)rp[i]);
                                    k = pi < pmap.arr.size() ? pmap.arr[pi] : -1;
                                } else {
                                    k = pmap.get(pbase + (int64_t)rp[i]);
                                }
                                if (k >= 0) na[k]++;
                            };
                            uint64_t i = b;
                            for (; i + 64 <= e; i += 64) {
                                uint64_t m = eqmask64(pw + i, pzv) & eqmask64(sc + i, scv);
                                while (m) {
                                    hit(i + (uint64_t)__builtin_ctzll(m));
                                    m &= m - 1;
                                }
                            }
                            for (; i < e; i++)
                                if (pw[i] == pzv && sc[i] == scv) hit(i);
                        });
                    });
                }
            });
        } else {
            // general: any encodings, per-row accessors
            for (uint64_t i = b; i < e; i++) {
                if (r_power.get(i) != 0) continue;
                if (r_state.str(i) != "R") continue;
                int32_t k = pmap.get(r_pump.get(i));
                if (k >= 0) na[k]++;
            }
        }
    };

    auto worker = [&](int tid) {
        Acc& a = acc[tid];
        a.nserv.assign(nsel, 0);
        a.nanom.assign(nsel, 0);
        a.cost.assign(nsel, 0);
        // phase 1: pump map
        if (n_pchunks) {
            uint64_t c;
            while ((c = next_p.fetch_add(1, std::memory_order_relaxed)) < n_pchunks)
                fill_pumps(c * PCH, std::min(P.rows, (c + 1) * PCH));
            p_done.fetch_add(1, std::memory_order_acq_rel);
            int spins = 0;
            while (p_done.load(std::memory_order_acquire) < T) {
                if (++spins > 64) std::this_thread::yield(); else _mm_pause();
            }
        }
        // phase 2: scans
        uint64_t w;
        while ((w = next_w.fetch_add(1, std::memory_order_relaxed)) < n_items) {
            if (w < n_vchunks) scan_service(w * VCH, std::min(V.rows, (w + 1) * VCH), a);
            else {
                uint64_t c = w - n_vchunks;
                scan_reading(c * RCH, std::min(R.rows, (c + 1) * RCH), a);
            }
        }
    };

    if (rbr % RCH != 0) { fprintf(stderr, "ASSUMPTION VIOLATED: reading block_rows multiple of 16384\n"); return 3; }

    std::vector<std::thread> th;
    th.reserve(T);
    for (int t = 1; t < T; t++) th.emplace_back(worker, t);
    worker(0);
    for (auto& x : th) x.join();

    // ---------------- merge ----------------
    struct Res { uint64_t nanom; i128 cost; uint64_t nserv; int64_t sid; uint32_t row; };
    std::vector<Res> res;
    const int64_t cbase = v_cost.base;
    for (size_t k = 0; k < nsel; k++) {
        uint64_t na = 0, ns = 0;
        i128 c = 0;
        for (int t = 0; t < T; t++) { na += acc[t].nanom[k]; ns += acc[t].nserv[k]; c += acc[t].cost[k]; }
        if (na == 0 || ns == 0) continue;
        c += (i128)cbase * (i128)ns;
        uint32_t row = sel_rows[k];
        res.push_back(Res{na, c, ns, s_id.get(row), row});
    }
    auto better = [](const Res& x, const Res& y) {
        if (x.nanom != y.nanom) return x.nanom > y.nanom;
        if (x.cost != y.cost) return x.cost > y.cost;
        return x.sid < y.sid;
    };
    size_t lim = std::min<size_t>(25, res.size());
    std::partial_sort(res.begin(), res.begin() + lim, res.end(), better);

    std::string out;
    out.reserve(lim * 96);
    char buf[160];
    for (size_t i = 0; i < lim; i++) {
        const Res& r = res[i];
        char* o = buf;
        o = format_int(r.sid, o); *o++ = '|';
        out.append(buf, o - buf);
        std::string_view nm = s_name.str(r.row);
        out.append(nm.data(), nm.size());
        o = buf; *o++ = '|';
        o = format_int((int64_t)r.nserv, o); *o++ = '|';
        o = format_dec128(r.cost, o); *o++ = '|';
        o = format_int((int64_t)r.nanom, o); *o++ = '\n';
        out.append(buf, o - buf);
    }
    fwrite(out.data(), 1, out.size(), stdout);
    fflush(stdout);
    return 0;
}
