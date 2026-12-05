// U3: sites on two soil types: service spend since a day against anomalies (running but zero power).
// Usage: ./query <store_dir> <num_threads> <$1 date> <$2 soil> <$3 soil>
#include "/path/to/AgentDB/ProbeExp/b3_pumps/published/store.h"
#include <immintrin.h>
#include <algorithm>
#include <cstdio>
#include <cstring>
#include <string>
#include <unordered_map>
#include <vector>

using namespace agentdb;

static void violated(const char* what) {
    fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    exit(3);
}

// CAST(s AS DATE) for 'YYYY-MM-DD' (optionally signed / longer year)
static int64_t parse_date(const std::string& s) {
    long long y; unsigned m, d; char c1, c2;
    if (sscanf(s.c_str(), "%lld%c%u%c%u", &y, &c1, &m, &c2, &d) != 5 || c1 != '-' || c2 != '-' || m < 1 || m > 12 ||
        d < 1 || d > 31) {
        fprintf(stderr, "bad date parameter: %s\n", s.c_str());
        exit(2);
    }
    return days_from_civil(y, m, d);
}

// Maps a key value to a compact int32 slot (-1 = not selected). Dense keys: direct array by row (fast path);
// otherwise a direct array over [min,max] if small, else a hash map (general path).
struct KeyMap {
    int64_t off = 0;                 // index = value - off
    std::vector<int32_t> arr;        // direct array
    std::unordered_map<int64_t, int32_t> hm;
    bool use_hash = false;
    int32_t lookup(int64_t v) const {
        if (!use_hash) {
            int64_t i = v - off;
            return (i >= 0 && i < (int64_t)arr.size()) ? arr[i] : -1;
        }
        auto it = hm.find(v);
        return it == hm.end() ? -1 : it->second;
    }
};

struct Acc {
    std::vector<uint64_t> anom, nsvc;
    std::vector<int64_t> cost;
    char pad[64];
};

int main(int argc, char** argv) {
    if (argc != 6) {
        fprintf(stderr, "usage: %s <store_dir> <num_threads> <date> <soil1> <soil2>\n", argv[0]);
        return 2;
    }
    const std::string dir = argv[1];
    int T = std::max(1, atoi(argv[2]));
    const int64_t since = parse_date(argv[3]);
    const std::string soil1 = argv[4], soil2 = argv[5];

    Store st = Store::open(dir);
    const Table &S = st.table("site"), &P = st.table("pump"), &R = st.table("reading"), &V = st.table("service");
    const Column &s_id = S.col("s_id"), &s_name = S.col("s_name"), &s_soil = S.col("s_soil");
    const Column &p_id = P.col("p_id"), &p_site = P.col("p_site");
    const Column &r_pump = R.col("r_pump"), &r_power = R.col("r_power"), &r_state = R.col("r_state");
    const Column &v_pump = V.col("v_pump"), &v_day = V.col("v_day"), &v_cost = V.col("v_cost");

    // ---------------- sites: soil filter -> compact slot ----------------
    std::vector<uint32_t> sel_rows;           // slot -> site row
    std::vector<int32_t> slot_of_site(S.rows, -1);
    {
        bool fast = s_soil.enc == Enc::Char1;
        fprintf(stderr, "PATH s_soil_char1=%s\n", fast ? "fast" : "general");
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

    // ---------------- site key -> slot ----------------
    KeyMap site_map;
    {
        bool fast = s_id.dense;
        fprintf(stderr, "PATH s_id_dense=%s\n", fast ? "fast" : "general");
        if (fast) { site_map.off = s_id.base; site_map.arr = slot_of_site; }
        else {
            site_map.use_hash = true;
            for (uint64_t i = 0; i < S.rows; i++) site_map.hm.emplace(s_id.get(i), slot_of_site[i]);
        }
    }

    // ---------------- pump key -> site slot ----------------
    KeyMap pump_map;
    {
        bool fast = p_id.dense;
        fprintf(stderr, "PATH p_id_dense=%s\n", fast ? "fast" : "general");
        std::vector<int32_t> slot_of_pump(P.rows);
        p_site.visit([&](auto ps) {
            for (uint64_t i = 0; i < P.rows; i++) slot_of_pump[i] = site_map.lookup(p_site.base + (int64_t)ps[i]);
        });
        if (fast) { pump_map.off = p_id.base; pump_map.arr = std::move(slot_of_pump); }
        else if (P.rows > 0 && (uint64_t)(p_id.max - p_id.min) < (1ull << 26)) {
            pump_map.off = p_id.min;
            pump_map.arr.assign((size_t)(p_id.max - p_id.min + 1), -1);
            for (uint64_t i = 0; i < P.rows; i++) pump_map.arr[p_id.get(i) - p_id.min] = slot_of_pump[i];
        } else {
            pump_map.use_hash = true;
            for (uint64_t i = 0; i < P.rows; i++) pump_map.hm.emplace(p_id.get(i), slot_of_pump[i]);
        }
    }
    // FK ranges must lie within the pump key range (data document guarantees it; cheap check of the store facts)
    if (R.rows > 0 && (r_pump.min < p_id.min || r_pump.max > p_id.max)) violated("r_pump outside p_id range");
    if (V.rows > 0 && (v_pump.min < p_id.min || v_pump.max > p_id.max)) violated("v_pump outside p_id range");
    const bool pump_direct = !pump_map.use_hash;
    const int32_t* pslot = pump_map.arr.data();

    // ---------------- reading predicate: r_state = 'R' AND r_power = 0 ----------------
    // state: Char1/Dict -> compare codes; Plain -> per-row strings (general)
    const bool state_codes = (r_state.enc == Enc::Char1 || r_state.enc == Enc::Dict);
    fprintf(stderr, "PATH r_state_codes=%s\n", state_codes ? "fast" : "general");
    int64_t state_code = -1;
    if (r_state.enc == Enc::Char1) state_code = r_state.counts['R'] ? 'R' : -1;
    else if (r_state.enc == Enc::Dict) state_code = r_state.find_code("R");
    bool anom_possible = R.rows > 0 && K > 0 && r_power.min <= 0 && r_power.max >= 0 && (!state_codes || state_code >= 0);
    const int64_t pz = 0 - r_power.base;     // stored value for power == 0

    // ---------------- work split ----------------
    const uint64_t CH = 16384;
    const uint64_t nRc = anom_possible ? (R.rows + CH - 1) / CH : 0;
    const bool svc_possible = V.rows > 0 && K > 0 && v_day.max >= since;
    const uint64_t nVc = svc_possible ? (V.rows + CH - 1) / CH : 0;
    const uint64_t nwork = nRc + nVc;
    T = (int)std::min<uint64_t>((uint64_t)T, std::max<uint64_t>(1, nwork));
    std::vector<Acc> acc(T);
    for (auto& a : acc) { a.anom.assign(K, 0); a.nsvc.assign(K, 0); a.cost.assign(K, 0); }

    const int64_t radj = r_pump.base - pump_map.off;   // direct index = stored + radj
    const int64_t vadj = v_pump.base - pump_map.off;

    auto do_reading = [&](uint64_t b, uint64_t e, Acc& a) {
        uint64_t* cnt = a.anom.data();
        {   // zone-map skip (exact per block): power == 0 impossible in every block touched by [b,e)
            bool any = false;
            for (uint64_t blk = b / R.block_rows; blk <= (e - 1) / R.block_rows; blk++)
                any |= (r_power.zmin(blk) <= 0 && r_power.zmax(blk) >= 0);
            if (!any) return;
        }
        if (!state_codes) {
            for (uint64_t i = b; i < e; i++) {
                if (r_power.get(i) != 0 || r_state.str(i) != "R") continue;
                int32_t s = pump_map.lookup(r_pump.get(i));
                if (s >= 0) cnt[s]++;
            }
            return;
        }
        r_state.visit_codes([&](auto stc) {
            r_power.visit([&](auto pw) {
                r_pump.visit([&](auto pp) {
                    auto hit = [&](uint64_t i) {
                        int32_t s = pump_direct ? pslot[(int64_t)pp[i] + radj]
                                                : pump_map.lookup(r_pump.base + (int64_t)pp[i]);
                        if (s >= 0) cnt[s]++;
                    };
                    uint64_t i = b;
#ifdef __AVX512BW__
                    using SC = std::remove_cv_t<std::remove_reference_t<decltype(stc[0])>>;
                    using PW = std::remove_cv_t<std::remove_reference_t<decltype(pw[0])>>;
                    if constexpr (std::is_same_v<SC, uint8_t> && std::is_same_v<PW, uint16_t>) {
                        const __m512i vs = _mm512_set1_epi8((char)(uint8_t)state_code);
                        const __m512i vz = _mm512_set1_epi16((short)(uint16_t)pz);
                        for (; i + 64 <= e; i += 64) {
                            __mmask64 ms = _mm512_cmpeq_epi8_mask(_mm512_loadu_si512(stc + i), vs);
                            uint64_t m0 = _mm512_cmpeq_epi16_mask(_mm512_loadu_si512(pw + i), vz);
                            uint64_t m1 = _mm512_cmpeq_epi16_mask(_mm512_loadu_si512(pw + i + 32), vz);
                            uint64_t m = (uint64_t)ms & (m0 | (m1 << 32));
                            while (m) { hit(i + __builtin_ctzll(m)); m &= m - 1; }
                        }
                    }
#endif
                    for (; i < e; i++)
                        if ((int64_t)stc[i] == state_code && (int64_t)pw[i] == pz) hit(i);
                });
            });
        });
    };

    auto do_service = [&](uint64_t b, uint64_t e, Acc& a) {
        {
            bool any = false;
            for (uint64_t blk = b / V.block_rows; blk <= (e - 1) / V.block_rows; blk++) any |= v_day.zmax(blk) >= since;
            if (!any) return;
        }
        uint32_t sel[CH];
        uint32_t n = 0;
        if (since <= v_day.min) { for (uint64_t i = b; i < e; i++) sel[n++] = (uint32_t)(i - b); }
        else {
            const int64_t th = since - v_day.base;   // stored >= th
            v_day.visit([&](auto d) {
                for (uint64_t i = b; i < e; i++) { sel[n] = (uint32_t)(i - b); n += ((int64_t)d[i] >= th); }
            });
        }
        if (!n) return;
        int32_t slot[CH];
        v_pump.visit([&](auto vp) {
            for (uint32_t j = 0; j < n; j++) {
                uint64_t i = b + sel[j];
                slot[j] = pump_direct ? pslot[(int64_t)vp[i] + vadj] : pump_map.lookup(v_pump.base + (int64_t)vp[i]);
            }
        });
        v_cost.visit([&](auto vc) {
            for (uint32_t j = 0; j < n; j++) {
                int32_t s = slot[j];
                if (s < 0) continue;
                a.nsvc[s]++;
                a.cost[s] += (int64_t)vc[b + sel[j]];   // base added once per row below
            }
        });
    };

    parallel_for(nwork, T, [&](size_t w, int tid) {
        Acc& a = acc[tid];
        if (w < nRc) do_reading(w * CH, std::min(R.rows, (w + 1) * CH), a);
        else { uint64_t c = w - nRc; do_service(c * CH, std::min(V.rows, (c + 1) * CH), a); }
    });

    // ---------------- merge, filter (inner joins), order, limit ----------------
    struct Row { int64_t id; uint64_t nsvc; int64_t cost; uint64_t nanom; uint32_t srow; };
    std::vector<Row> rows;
    for (size_t k = 0; k < K; k++) {
        uint64_t an = 0, ns = 0; int64_t c = 0;
        for (int t = 0; t < T; t++) { an += acc[t].anom[k]; ns += acc[t].nsvc[k]; c += acc[t].cost[k]; }
        if (an == 0 || ns == 0) continue;
        c += v_cost.base * (int64_t)ns;
        rows.push_back({s_id.get(sel_rows[k]), ns, c, an, sel_rows[k]});
    }
    auto cmp = [](const Row& x, const Row& y) {
        if (x.nanom != y.nanom) return x.nanom > y.nanom;
        if (x.cost != y.cost) return x.cost > y.cost;
        return x.id < y.id;
    };
    size_t L = std::min<size_t>(25, rows.size());
    std::partial_sort(rows.begin(), rows.begin() + L, rows.end(), cmp);
    std::string out;
    char buf[64];
    for (size_t i = 0; i < L; i++) {
        const Row& r = rows[i];
        out.append(buf, format_int(r.id, buf) - buf); out += '|';
        out += s_name.str(r.srow); out += '|';
        out.append(buf, format_int((int64_t)r.nsvc, buf) - buf); out += '|';
        out.append(buf, format_decimal(r.cost, buf) - buf); out += '|';
        out.append(buf, format_int((int64_t)r.nanom, buf) - buf); out += '\n';
    }
    fwrite(out.data(), 1, out.size(), stdout);
    return 0;
}
