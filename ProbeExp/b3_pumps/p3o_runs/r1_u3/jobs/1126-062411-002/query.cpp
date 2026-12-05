#include "store.h"
#include <cstdio>
#include <cstring>
#include <algorithm>
#include <unordered_map>
#include <immintrin.h>
using namespace agentdb;

static bool parse_date(const char* s, int64_t& out) {
    if (strlen(s) != 10 || s[4] != '-' || s[7] != '-') return false;
    out = date(s); return true;
}

struct TL {  // per-thread aggregates (index NS = dummy slot)
    std::vector<int64_t> nsv, cost, anom;
};

// mask of 64 rows: pw[i+k] == pz
template <class W> static inline uint64_t eq_mask64(const W* p, W pz) {
#if defined(__AVX512BW__)
    if constexpr (sizeof(W) == 1) {
        return _mm512_cmpeq_epi8_mask(_mm512_loadu_si512(p), _mm512_set1_epi8((char)pz));
    } else if constexpr (sizeof(W) == 2) {
        __m512i v = _mm512_set1_epi16((short)pz);
        uint64_t a = _mm512_cmpeq_epi16_mask(_mm512_loadu_si512(p), v);
        uint64_t b = _mm512_cmpeq_epi16_mask(_mm512_loadu_si512(p + 32), v);
        return a | (b << 32);
    } else if constexpr (sizeof(W) == 4) {
        __m512i v = _mm512_set1_epi32((int)pz);
        uint64_t m = 0;
        for (int k = 0; k < 4; k++) m |= (uint64_t)_mm512_cmpeq_epi32_mask(_mm512_loadu_si512(p + 16 * k), v) << (16 * k);
        return m;
    } else {
        __m512i v = _mm512_set1_epi64((long long)pz);
        uint64_t m = 0;
        for (int k = 0; k < 8; k++) m |= (uint64_t)_mm512_cmpeq_epi64_mask(_mm512_loadu_si512(p + 8 * k), v) << (8 * k);
        return m;
    }
#else
    uint64_t m = 0;
    for (int k = 0; k < 64; k++) m |= (uint64_t)(p[k] == pz) << k;
    return m;
#endif
}
static inline uint64_t byte_mask64(const uint8_t* p, uint8_t c) {
#if defined(__AVX512BW__)
    return _mm512_cmpeq_epi8_mask(_mm512_loadu_si512(p), _mm512_set1_epi8((char)c));
#else
    uint64_t m = 0;
    for (int k = 0; k < 64; k++) m |= (uint64_t)(p[k] == c) << k;
    return m;
#endif
}

int main(int argc, char** argv) {
    if (argc < 6) { fprintf(stderr, "usage: query <store> <threads> <date> <soil1> <soil2>\n"); return 2; }
    int T = std::max(1, atoi(argv[2]));
    int64_t d1;
    if (!parse_date(argv[3], d1)) { fprintf(stderr, "bad date\n"); return 2; }
    std::string s2 = argv[4], s3 = argv[5];

    static const char* const cols[] = {"site.s_id", "site.s_name", "site.s_soil", "pump.p_id", "pump.p_site",
        "reading.r_pump", "reading.r_state", "reading.r_power", "service.v_pump", "service.v_day", "service.v_cost", nullptr};
    Store st = Store::open(argv[1], false, cols);
    const Table &S = st.table("site"), &P = st.table("pump"), &R = st.table("reading"), &V = st.table("service");
    const Column &s_id = S.col("s_id"), &s_name = S.col("s_name"), &s_soil = S.col("s_soil");
    const Column &p_id = P.col("p_id"), &p_site = P.col("p_site");
    const Column &r_pump = R.col("r_pump"), &r_state = R.col("r_state"), &r_power = R.col("r_power");
    const Column &v_pump = V.col("v_pump"), &v_day = V.col("v_day"), &v_cost = V.col("v_cost");

    // ---- site selection by soil
    const uint64_t NS = S.rows;
    std::vector<uint8_t> soil_ok(NS, 0);
    bool any_site = false;
    if (s_soil.enc == Enc::Char1 && s2.size() == 1 && s3.size() == 1) {
        const uint8_t* sp = (const uint8_t*)s_soil.data;
        uint8_t a = (uint8_t)s2[0], b = (uint8_t)s3[0];
        for (uint64_t i = 0; i < NS; i++) { soil_ok[i] = (sp[i] == a) | (sp[i] == b); any_site |= soil_ok[i]; }
    } else {
        for (uint64_t i = 0; i < NS; i++) {
            std::string_view sv = s_soil.str(i);
            soil_ok[i] = (sv == s2) || (sv == s3);
            any_site |= soil_ok[i];
        }
    }
    // ---- site key -> site row
    bool sdense = s_id.dense;
    fprintf(stderr, "PATH s_id_dense=%s\n", sdense ? "fast" : "general");
    std::unordered_map<int64_t, int32_t> smap;
    if (!sdense) { smap.reserve(NS * 2); for (uint64_t i = 0; i < NS; i++) smap[s_id.get(i)] = (int32_t)i; }
    // ---- pump row -> selected site row (or NS = dummy)
    const uint64_t NP = P.rows;
    std::vector<int32_t> psite(NP);
    p_site.visit([&](auto ps) {
        for (uint64_t i = 0; i < NP; i++) {
            int64_t key = p_site.base + (int64_t)ps[i];
            int64_t sr;
            if (sdense) { sr = key - s_id.base; if (sr < 0 || (uint64_t)sr >= NS) sr = -1; }
            else { auto it = smap.find(key); sr = it == smap.end() ? -1 : it->second; }
            psite[i] = (sr >= 0 && soil_ok[sr]) ? (int32_t)sr : (int32_t)NS;
        }
    });
    bool pdense = p_id.dense;
    fprintf(stderr, "PATH p_id_dense=%s\n", pdense ? "fast" : "general");
    std::unordered_map<int64_t, int32_t> pmap;
    if (!pdense) { pmap.reserve(NP * 2); for (uint64_t i = 0; i < NP; i++) pmap[p_id.get(i)] = (int32_t)i; }
    auto site_of_pumpkey = [&](int64_t key) -> int32_t {
        if (pdense) { int64_t r = key - p_id.base; return (r >= 0 && (uint64_t)r < NP) ? psite[r] : (int32_t)NS; }
        auto it = pmap.find(key); return it == pmap.end() ? (int32_t)NS : psite[it->second];
    };

    // ---- work plan
    bool st_char1 = r_state.enc == Enc::Char1;
    fprintf(stderr, "PATH r_state_char1=%s\n", st_char1 ? "fast" : "general");
    bool do_v = any_site && V.rows > 0 && d1 <= v_day.max;
    bool do_r = any_site && R.rows > 0 && r_power.min <= 0 && 0 <= r_power.max &&
                (!st_char1 || !r_state.counts || r_state.counts['R'] > 0);
    const size_t RCH = 32768, VCH = 16384;
    size_t nr = do_r ? (R.rows + RCH - 1) / RCH : 0;
    size_t nv = do_v ? (V.rows + VCH - 1) / VCH : 0;
    {   // thread-count cap by work size (~3 MB of column data per thread); creating idle threads costs more than it saves
        double bytes = (do_r ? (double)R.rows * (1 + std::max(1, r_power.width) + std::max(1, r_pump.width)) : 0.0) +
                       (do_v ? (double)V.rows * (std::max(1, v_day.width) + std::max(1, v_pump.width) + std::max(1, v_cost.width)) : 0.0);
        int cap = (int)std::max(1.0, bytes / 3.0e6 + 1);
        T = std::min(T, cap);
    }
    std::vector<TL> tl(T);

    bool v_all = d1 <= v_day.min;
    uint64_t vthr = v_all ? 0 : (uint64_t)(d1 - v_day.base);
    int64_t vpadj = v_pump.base - p_id.base;
    int64_t rpadj = r_pump.base - p_id.base;
    uint64_t pz = (uint64_t)(0 - r_power.base);

    parallel_for(nr + nv, T, [&](size_t task, int tid) {
        TL& L = tl[tid];
        if (task < nr) {
            if (L.anom.empty()) L.anom.assign(NS + 1, 0);
            int64_t* a = L.anom.data();
            size_t b = task * RCH, e = std::min<size_t>(R.rows, b + RCH);
            size_t blk = b / R.block_rows;
            if (r_power.zmin(blk) > 0 || r_power.zmax(blk) < 0) return;
            if (st_char1) {
                const uint8_t* stt = (const uint8_t*)r_state.data;
                r_power.visit([&](auto pw) { r_pump.visit([&](auto rp) {
                    using PW = std::remove_cv_t<std::remove_pointer_t<decltype(pw)>>;
                    auto hit = [&](size_t i) {
                        int32_t s = pdense ? psite[rpadj + (int64_t)rp[i]] : site_of_pumpkey(r_pump.base + (int64_t)rp[i]);
                        a[s]++;
                    };
                    size_t i = b;
                    if constexpr (std::is_pointer_v<decltype(pw)>) {
                        PW z = (PW)pz;
                        for (; i + 64 <= e; i += 64) {
                            uint64_t m = byte_mask64(stt + i, 'R');
                            if (!m) continue;
                            m &= eq_mask64<PW>(pw + i, z);
                            while (m) { hit(i + __builtin_ctzll(m)); m &= m - 1; }
                        }
                    }
                    for (; i < e; i++)
                        if (stt[i] == 'R' && (uint64_t)pw[i] == pz) hit(i);
                }); });
            } else {
                r_power.visit([&](auto pw) {
                    for (size_t i = b; i < e; i++) {
                        if ((uint64_t)pw[i] != pz || r_state.str(i) != "R") continue;
                        a[site_of_pumpkey(r_pump.get(i))]++;
                    }
                });
            }
        } else {
            if (L.nsv.empty()) { L.nsv.assign(NS + 1, 0); L.cost.assign(NS + 1, 0); }
            int64_t* n = L.nsv.data(); int64_t* co = L.cost.data();
            size_t b = (task - nr) * VCH, e = std::min<size_t>(V.rows, b + VCH);
            if (!v_all && v_day.zmax(b / V.block_rows) < d1) return;
            const int32_t* ps = psite.data();
            const int32_t dummy = (int32_t)NS;
            v_day.visit([&](auto dy) { v_pump.visit([&](auto vp) { v_cost.visit([&](auto vc) {
                for (size_t i = b; i < e; i++) {
                    int32_t s = pdense ? ps[vpadj + (int64_t)vp[i]] : site_of_pumpkey(v_pump.base + (int64_t)vp[i]);
                    s = ((uint64_t)dy[i] >= vthr) ? s : dummy;
                    n[s]++; co[s] += (int64_t)vc[i];
                }
            }); }); });
        }
    });
    // ---- merge
    std::vector<int64_t> nsv(NS, 0), cost(NS, 0), anom(NS, 0);
    for (int t = 0; t < T; t++) {
        if (!tl[t].nsv.empty()) for (uint64_t s = 0; s < NS; s++) { nsv[s] += tl[t].nsv[s]; cost[s] += tl[t].cost[s]; }
        if (!tl[t].anom.empty()) for (uint64_t s = 0; s < NS; s++) anom[s] += tl[t].anom[s];
    }
    struct Row { int64_t id, n, cost, an; uint32_t sr; };
    std::vector<Row> rows;
    for (uint64_t s = 0; s < NS; s++) {
        if (nsv[s] == 0 || anom[s] == 0) continue;
        rows.push_back({s_id.get(s), nsv[s], cost[s] + v_cost.base * nsv[s], anom[s], (uint32_t)s});
    }
    auto cmp = [](const Row& a, const Row& b) {
        if (a.an != b.an) return a.an > b.an;
        if (a.cost != b.cost) return a.cost > b.cost;
        return a.id < b.id;
    };
    size_t K = std::min<size_t>(25, rows.size());
    std::partial_sort(rows.begin(), rows.begin() + K, rows.end(), cmp);
    std::string out; char buf[64];
    for (size_t i = 0; i < K; i++) {
        const Row& r = rows[i];
        out.append(buf, format_int(r.id, buf) - buf); out += '|';
        out += s_name.str(r.sr); out += '|';
        out.append(buf, format_int(r.n, buf) - buf); out += '|';
        out.append(buf, format_decimal(r.cost, buf) - buf); out += '|';
        out.append(buf, format_int(r.an, buf) - buf); out += '\n';
    }
    fwrite(out.data(), 1, out.size(), stdout);
    fflush(stdout); fflush(stderr);
    _exit(0);
}
