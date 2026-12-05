#include "/path/to/AgentDB/ProbeExp/b3_pumps/published/store.h"
#include <cstdio>
#include <cstring>
#include <algorithm>
#include <unordered_map>
using namespace agentdb;

static bool parse_date(const char* s, int64_t& out) {
    if (strlen(s) != 10 || s[4] != '-' || s[7] != '-') return false;
    out = date(s); return true;
}

int main(int argc, char** argv) {
    if (argc < 6) { fprintf(stderr, "usage: query <store> <threads> <date> <soil1> <soil2>\n"); return 2; }
    int T = std::max(1, atoi(argv[2]));
    int64_t d1;
    if (!parse_date(argv[3], d1)) { fprintf(stderr, "bad date\n"); return 2; }
    std::string s2 = argv[4], s3 = argv[5];

    Store st = Store::open(argv[1]);
    const Table &S = st.table("site"), &P = st.table("pump"), &R = st.table("reading"), &V = st.table("service");
    const Column &s_id = S.col("s_id"), &s_name = S.col("s_name"), &s_soil = S.col("s_soil");
    const Column &p_id = P.col("p_id"), &p_site = P.col("p_site");
    const Column &r_pump = R.col("r_pump"), &r_state = R.col("r_state"), &r_power = R.col("r_power");
    const Column &v_pump = V.col("v_pump"), &v_day = V.col("v_day"), &v_cost = V.col("v_cost");

    // ---- site selection by soil
    const uint64_t NS = S.rows;
    std::vector<uint8_t> soil_ok(NS, 0);
    for (uint64_t i = 0; i < NS; i++) {
        std::string_view sv = s_soil.str(i);
        soil_ok[i] = (sv == s2) || (sv == s3);
    }
    // ---- site key -> site row
    bool sdense = s_id.dense;
    fprintf(stderr, "PATH s_id_dense=%s\n", sdense ? "fast" : "general");
    std::unordered_map<int64_t, int32_t> smap;
    if (!sdense) { smap.reserve(NS * 2); for (uint64_t i = 0; i < NS; i++) smap[s_id.get(i)] = (int32_t)i; }
    auto site_row = [&](int64_t key) -> int32_t {
        if (sdense) return (int32_t)(key - s_id.base);
        auto it = smap.find(key); return it == smap.end() ? -1 : it->second;
    };
    // ---- pump row -> selected site row (or -1)
    const uint64_t NP = P.rows;
    std::vector<int32_t> psite(NP);
    for (uint64_t i = 0; i < NP; i++) {
        int32_t sr = site_row(p_site.get(i));
        psite[i] = (sr >= 0 && soil_ok[sr]) ? sr : -1;
    }
    bool pdense = p_id.dense;
    fprintf(stderr, "PATH p_id_dense=%s\n", pdense ? "fast" : "general");
    std::unordered_map<int64_t, int32_t> pmap;
    if (!pdense) { pmap.reserve(NP * 2); for (uint64_t i = 0; i < NP; i++) pmap[p_id.get(i)] = (int32_t)i; }
    // site of a pump key (selected only), -1 otherwise
    auto site_of_pumpkey = [&](int64_t key) -> int32_t {
        if (pdense) { int64_t r = key - p_id.base; return (r >= 0 && (uint64_t)r < NP) ? psite[r] : -1; }
        auto it = pmap.find(key); return it == pmap.end() ? -1 : psite[it->second];
    };

    bool any_site = false;
    for (uint64_t i = 0; i < NS; i++) any_site |= soil_ok[i];

    std::vector<std::vector<int64_t>> tn_srv(T), t_cost(T), t_anom(T);
    int64_t pbase_adj = pdense ? (r_pump.base - p_id.base) : 0;

    // ---- service scan
    if (any_site && V.rows > 0 && d1 <= v_day.max) {
        const size_t CH = 65536;
        size_t nch = (V.rows + CH - 1) / CH;
        bool all = d1 <= v_day.min;
        uint64_t thr = all ? 0 : (uint64_t)(d1 - v_day.base);
        int64_t vpadj = pdense ? (v_pump.base - p_id.base) : 0;
        parallel_for(nch, T, [&](size_t c, int tid) {
            auto& n = tn_srv[tid]; auto& co = t_cost[tid];
            if (n.empty()) { n.assign(NS, 0); co.assign(NS, 0); }
            size_t b = c * CH, e = std::min<size_t>(V.rows, b + CH);
            if (!all && v_day.zmax(b / V.block_rows) < d1) return;
            v_day.visit([&](auto dy) { v_pump.visit([&](auto vp) { v_cost.visit([&](auto vc) {
                for (size_t i = b; i < e; i++) {
                    if ((uint64_t)dy[i] < thr) continue;
                    int32_t s;
                    if (pdense) s = psite[vpadj + (int64_t)vp[i]];
                    else s = site_of_pumpkey(v_pump.base + (int64_t)vp[i]);
                    if (s < 0) continue;
                    n[s]++; co[s] += (int64_t)vc[i];
                }
            }); }); });
        });
    }
    // ---- reading scan: r_state='R' AND r_power=0
    if (any_site && R.rows > 0 && r_power.min <= 0 && 0 <= r_power.max && r_state.counts && r_state.counts['R'] > 0) {
        const size_t CH = 65536;
        size_t nch = (R.rows + CH - 1) / CH;
        uint64_t pz = (uint64_t)(0 - r_power.base);
        const uint8_t* stt = (const uint8_t*)r_state.data;
        parallel_for(nch, T, [&](size_t c, int tid) {
            auto& a = t_anom[tid];
            if (a.empty()) a.assign(NS, 0);
            size_t b = c * CH, e = std::min<size_t>(R.rows, b + CH);
            r_power.visit([&](auto pw) { r_pump.visit([&](auto rp) {
                for (size_t i = b; i < e; i++) {
                    if (stt[i] != 'R' || (uint64_t)pw[i] != pz) continue;
                    int32_t s;
                    if (pdense) s = psite[pbase_adj + (int64_t)rp[i]];
                    else s = site_of_pumpkey(r_pump.base + (int64_t)rp[i]);
                    if (s >= 0) a[s]++;
                }
            }); });
        });
    }
    // ---- merge
    std::vector<int64_t> nsv(NS, 0), cost(NS, 0), anom(NS, 0);
    for (int t = 0; t < T; t++) {
        if (!tn_srv[t].empty()) for (uint64_t s = 0; s < NS; s++) { nsv[s] += tn_srv[t][s]; cost[s] += t_cost[t][s]; }
        if (!t_anom[t].empty()) for (uint64_t s = 0; s < NS; s++) anom[s] += t_anom[t][s];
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
    return 0;
}
