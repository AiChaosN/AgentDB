#include "/path/to/AgentDB/ProbeExp/b3_pumps/published/store.h"
#include <unordered_map>
#include <cstdio>
using namespace agentdb;

static bool parse_date(const std::string& s, int64_t& d) {
    if (s.size() != 10 || s[4] != '-' || s[7] != '-') return false;
    for (int i : {0,1,2,3,5,6,8,9}) if (s[i] < '0' || s[i] > '9') return false;
    d = date(s.c_str()); return true;
}

int main(int argc, char** argv) {
    if (argc < 6) { fprintf(stderr, "usage: query <store> <threads> <date> <soil> <soil>\n"); return 2; }
    std::string dir = argv[1]; int T = std::max(1, atoi(argv[2]));
    int64_t since;
    if (!parse_date(argv[3], since)) { fprintf(stderr, "bad date\n"); return 2; }
    std::string soilA = argv[4], soilB = argv[5];
    Store st = Store::open(dir);
    const Table &S = st.table("site"), &P = st.table("pump"), &R = st.table("reading"), &V = st.table("service");
    const Column &s_id = S.col("s_id"), &s_soil = S.col("s_soil"), &p_id = P.col("p_id"), &p_site = P.col("p_site");
    const Column &r_pump = R.col("r_pump"), &r_state = R.col("r_state"), &r_power = R.col("r_power");
    const Column &v_pump = V.col("v_pump"), &v_day = V.col("v_day"), &v_cost = V.col("v_cost");

    // site filter
    std::vector<uint8_t> site_ok(S.rows, 0);
    bool any_site = false;
    for (uint64_t i = 0; i < S.rows; i++) {
        std::string_view v = s_soil.str(i);
        bool ok = v == soilA || v == soilB;
        site_ok[i] = ok; any_site |= ok;
    }
    // pump row -> site row (or -1 if site not selected)
    bool sdense = s_id.dense;
    fprintf(stderr, "PATH s_id_dense=%s\n", sdense ? "fast" : "general");
    std::unordered_map<int64_t, int32_t> sidx;
    if (!sdense) for (uint64_t i = 0; i < S.rows; i++) sidx[s_id.get(i)] = (int32_t)i;
    std::vector<int32_t> site_of_pump(P.rows);
    for (uint64_t i = 0; i < P.rows; i++) {
        int64_t sv = p_site.get(i); int64_t row;
        if (sdense) row = sv - s_id.base;
        else { auto it = sidx.find(sv); row = it == sidx.end() ? -1 : it->second; }
        if (row < 0 || (uint64_t)row >= S.rows) { fprintf(stderr, "ASSUMPTION VIOLATED: p_site references missing site\n"); return 3; }
        site_of_pump[i] = site_ok[row] ? (int32_t)row : -1;
    }
    bool pdense = p_id.dense;
    fprintf(stderr, "PATH p_id_dense=%s\n", pdense ? "fast" : "general");
    std::unordered_map<int64_t, int32_t> pidx;
    if (!pdense) for (uint64_t i = 0; i < P.rows; i++) pidx[p_id.get(i)] = (int32_t)i;
    auto pump_row = [&](int64_t pv) -> int64_t {
        if (pdense) return pv - p_id.base;
        auto it = pidx.find(pv); return it == pidx.end() ? -1 : it->second;
    };
    bool state_char1 = r_state.enc == Enc::Char1;
    fprintf(stderr, "PATH r_state_char1=%s\n", state_char1 ? "fast" : "general");

    std::vector<int64_t> anom(S.rows, 0), ncnt(S.rows, 0), cost(S.rows, 0);
    bool bad = false;
    std::atomic<bool> abad{false};
    if (any_site) {
        // ---- anomalies: r_state='R' AND r_power=0 ----
        bool possible = R.rows > 0 && r_power.min <= 0 && r_power.max >= 0 &&
                        (!state_char1 || r_state.counts['R'] > 0);
        if (possible) {
            int nt = std::min<int>(T, (int)R.nblocks);
            std::vector<std::vector<int64_t>> loc(nt, std::vector<int64_t>(S.rows, 0));
            uint64_t tp = (uint64_t)(0 - r_power.base);
            parallel_for(R.nblocks, nt, [&](size_t b, int tid) {
                if (r_power.zmin(b) > 0 || r_power.zmax(b) < 0) return;
                uint64_t lo = R.block_begin(b), hi = R.block_end(b);
                auto& L = loc[tid];
                r_power.visit([&](auto pw) { r_pump.visit([&](auto pp) {
                    if (state_char1) {
                        const uint8_t* stt = (const uint8_t*)r_state.data;
                        for (uint64_t i = lo; i < hi; i++) {
                            if (((uint64_t)pw[i] == tp) & (stt[i] == 'R')) {
                                int64_t pr = pump_row(r_pump.base + (int64_t)pp[i]);
                                if (pr < 0 || (uint64_t)pr >= P.rows) { abad = true; continue; }
                                int32_t s = site_of_pump[pr]; if (s >= 0) L[s]++;
                            }
                        }
                    } else {
                        for (uint64_t i = lo; i < hi; i++) {
                            if ((uint64_t)pw[i] == tp && r_state.str(i) == "R") {
                                int64_t pr = pump_row(r_pump.base + (int64_t)pp[i]);
                                if (pr < 0 || (uint64_t)pr >= P.rows) { abad = true; continue; }
                                int32_t s = site_of_pump[pr]; if (s >= 0) L[s]++;
                            }
                        }
                    }
                }); });
            });
            for (auto& L : loc) for (uint64_t s = 0; s < S.rows; s++) anom[s] += L[s];
        }
        // ---- services since $1 ----
        if (V.rows > 0 && v_day.max >= since) {
            int nt = std::min<int>(T, (int)V.nblocks);
            std::vector<std::vector<int64_t>> lc(nt, std::vector<int64_t>(S.rows, 0)), ls(nt, std::vector<int64_t>(S.rows, 0));
            int64_t dl = std::max(since, v_day.min) - v_day.base;  // stored threshold
            parallel_for(V.nblocks, nt, [&](size_t b, int tid) {
                if (v_day.zmax(b) < since) return;
                uint64_t lo = V.block_begin(b), hi = V.block_end(b);
                auto& C = lc[tid]; auto& Su = ls[tid];
                v_day.visit([&](auto dd) { v_pump.visit([&](auto pp) { v_cost.visit([&](auto cc) {
                    for (uint64_t i = lo; i < hi; i++) {
                        if ((int64_t)dd[i] >= dl) {
                            int64_t pr = pump_row(v_pump.base + (int64_t)pp[i]);
                            if (pr < 0 || (uint64_t)pr >= P.rows) { abad = true; continue; }
                            int32_t s = site_of_pump[pr];
                            if (s >= 0) { C[s]++; Su[s] += v_cost.base + (int64_t)cc[i]; }
                        }
                    }
                }); }); });
            });
            for (int t = 0; t < nt; t++) for (uint64_t s = 0; s < S.rows; s++) { ncnt[s] += lc[t][s]; cost[s] += ls[t][s]; }
        }
    }
    bad = abad;
    if (bad) { fprintf(stderr, "ASSUMPTION VIOLATED: foreign key references missing pump\n"); return 3; }
    std::vector<uint32_t> res;
    for (uint64_t s = 0; s < S.rows; s++) if (anom[s] > 0 && ncnt[s] > 0) res.push_back((uint32_t)s);
    auto cmp = [&](uint32_t a, uint32_t b) {
        if (anom[a] != anom[b]) return anom[a] > anom[b];
        if (cost[a] != cost[b]) return cost[a] > cost[b];
        return s_id.get(a) < s_id.get(b);
    };
    size_t k = std::min<size_t>(25, res.size());
    std::partial_sort(res.begin(), res.begin() + k, res.end(), cmp);
    std::string out; char buf[64];
    for (size_t j = 0; j < k; j++) {
        uint32_t s = res[j];
        out.append(buf, format_int(s_id.get(s), buf) - buf); out += '|';
        out += s_soil.rows ? std::string(S.col("s_name").str(s)) : ""; out += '|';
        out.append(buf, format_int(ncnt[s], buf) - buf); out += '|';
        out.append(buf, format_decimal(cost[s], buf) - buf); out += '|';
        out.append(buf, format_int(anom[s], buf) - buf); out += '\n';
    }
    fwrite(out.data(), 1, out.size(), stdout);
    return 0;
}
