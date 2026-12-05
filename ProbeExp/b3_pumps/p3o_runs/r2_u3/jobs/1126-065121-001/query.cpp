#include "store.h"
#include <cstdio>
#include <cstring>
#include <unordered_map>
#include <algorithm>
using namespace agentdb;

static bool parse_date(const char* s, int64_t& d) {
    if (strlen(s) != 10 || s[4] != '-' || s[7] != '-') return false;
    for (int i : {0,1,2,3,5,6,8,9}) if (s[i] < '0' || s[i] > '9') return false;
    int y = atoi(std::string(s, 4).c_str()), m = atoi(std::string(s + 5, 2).c_str()), dd = atoi(std::string(s + 8, 2).c_str());
    d = days_from_civil(y, m, dd);
    return true;
}

int main(int argc, char** argv) {
    if (argc < 6) { fprintf(stderr, "usage: query <store> <threads> <date> <soil1> <soil2>\n"); return 2; }
    std::string dir = argv[1];
    int T = std::max(1, atoi(argv[2]));
    int64_t since;
    if (!parse_date(argv[3], since)) { fprintf(stderr, "bad date\n"); return 2; }
    std::string s2 = argv[4], s3 = argv[5];

    Store st = Store::open(dir);
    const Table &S = st.table("site"), &P = st.table("pump"), &R = st.table("reading"), &V = st.table("service");
    const Column &s_id = S.col("s_id"), &s_name = S.col("s_name"), &s_soil = S.col("s_soil");
    const Column &p_id = P.col("p_id"), &p_site = P.col("p_site");
    const Column &r_pump = R.col("r_pump"), &r_power = R.col("r_power"), &r_state = R.col("r_state");
    const Column &v_pump = V.col("v_pump"), &v_day = V.col("v_day"), &v_cost = V.col("v_cost");

    // ---- selected sites -> compact index
    bool want[256] = {false};
    if (s2.size() == 1) want[(uint8_t)s2[0]] = true;
    if (s3.size() == 1) want[(uint8_t)s3[0]] = true;
    std::vector<int32_t> sel_of_site(S.rows, -1);
    std::vector<uint64_t> sel_rows;
    for (uint64_t i = 0; i < S.rows; i++) {
        uint8_t b = (uint8_t)s_soil.get(i);
        if (want[b]) { sel_of_site[i] = (int32_t)sel_rows.size(); sel_rows.push_back(i); }
    }
    const int64_t NS = (int64_t)sel_rows.size();

    // site key -> row
    bool site_dense = s_id.dense;
    fprintf(stderr, "PATH s_id_dense=%s\n", site_dense ? "fast" : "general");
    std::unordered_map<int64_t, uint64_t> site_map;
    if (!site_dense) { site_map.reserve(S.rows * 2); for (uint64_t i = 0; i < S.rows; i++) site_map[s_id.get(i)] = i; }
    auto site_row = [&](int64_t key) -> int64_t {
        if (site_dense) return key - s_id.base;
        auto it = site_map.find(key); return it == site_map.end() ? -1 : (int64_t)it->second;
    };

    // ---- pump key -> selected site idx (-1 if not selected)
    bool pump_dense = p_id.dense;
    fprintf(stderr, "PATH p_id_dense=%s\n", pump_dense ? "fast" : "general");
    std::vector<int32_t> sel_of_pump(P.rows, -1);
    for (uint64_t i = 0; i < P.rows; i++) {
        int64_t sr = site_row(p_site.get(i));
        if (sr < 0 || sr >= (int64_t)S.rows) { fprintf(stderr, "ASSUMPTION VIOLATED: p_site references missing site\n"); return 3; }
        sel_of_pump[i] = sel_of_site[sr];
    }
    std::unordered_map<int64_t, int32_t> pump_map; // general path: key -> sel idx
    if (!pump_dense) { pump_map.reserve(P.rows * 2); for (uint64_t i = 0; i < P.rows; i++) pump_map[p_id.get(i)] = sel_of_pump[i]; }
    auto pump_sel = [&](int64_t key) -> int32_t {
        if (pump_dense) {
            int64_t r = key - p_id.base;
            if (r < 0 || r >= (int64_t)P.rows) return -2;
            return sel_of_pump[r];
        }
        auto it = pump_map.find(key); return it == pump_map.end() ? -2 : it->second;
    };

    std::vector<std::string> out;
    if (NS > 0) {
        // anomaly predicate: r_state=='R' && r_power==0
        bool anyR = r_state.counts ? r_state.counts[(uint8_t)'R'] > 0 : true;
        bool zeroIn = r_power.min <= 0 && r_power.max >= 0 && R.rows > 0;
        const uint64_t CH = 65536;
        uint64_t nRch = (anyR && zeroIn) ? (R.rows + CH - 1) / CH : 0;
        uint64_t nVch = (V.rows + CH - 1) / CH;
        int Tn = (int)std::max<uint64_t>(1, std::min<uint64_t>((uint64_t)T, nRch + nVch));
        std::vector<std::vector<int64_t>> anom(Tn, std::vector<int64_t>(NS, 0)), scnt(Tn, std::vector<int64_t>(NS, 0)), ssum(Tn, std::vector<int64_t>(NS, 0));
        std::atomic<bool> bad{false};
        const uint8_t* state = (const uint8_t*)r_state.data;
        const int64_t* rpz = r_power.zmap;
        parallel_for(nVch + nRch, Tn, [&](size_t w, int tid) {
            if (w < nVch) {
                uint64_t b = w * CH, e = std::min(V.rows, b + CH);
                int64_t* cnt = scnt[tid].data(); int64_t* sum = ssum[tid].data();
                if (v_day.zmap && (b % V.block_rows == 0) && CH == V.block_rows && v_day.zmax(b / CH) < since) return;
                int64_t dthr = since - v_day.base;
                v_day.visit([&](auto dp) { v_pump.visit([&](auto pp) { v_cost.visit([&](auto cp) {
                    for (uint64_t i = b; i < e; i++) {
                        if ((int64_t)dp[i] < dthr) continue;
                        int32_t s = pump_sel(v_pump.base + (int64_t)pp[i]);
                        if (s < 0) { if (s == -2) bad = true; continue; }
                        cnt[s]++; sum[s] += v_cost.base + (int64_t)cp[i];
                    }
                }); }); });
            } else {
                uint64_t c = w - nVch;
                uint64_t b = c * CH, e = std::min(R.rows, b + CH);
                if (rpz && CH == R.block_rows && (rpz[2 * c] > 0 || rpz[2 * c + 1] < 0)) return;
                int64_t* an = anom[tid].data();
                uint64_t pz = (uint64_t)(0 - r_power.base);
                r_power.visit([&](auto pw) { r_pump.visit([&](auto pp) {
                    for (uint64_t i = b; i < e; i++) {
                        if ((uint64_t)pw[i] != pz || state[i] != 'R') continue;
                        int32_t s = pump_sel(r_pump.base + (int64_t)pp[i]);
                        if (s < 0) { if (s == -2) bad = true; continue; }
                        an[s]++;
                    }
                }); });
            }
        });
        if (bad) { fprintf(stderr, "ASSUMPTION VIOLATED: foreign key references missing pump\n"); return 3; }
        struct Row { int64_t sid, n_service, cost, n_anom; uint64_t srow; };
        std::vector<Row> rows;
        for (int64_t s = 0; s < NS; s++) {
            int64_t a = 0, c = 0, m = 0;
            for (int t = 0; t < Tn; t++) { a += anom[t][s]; c += scnt[t][s]; m += ssum[t][s]; }
            if (a > 0 && c > 0) rows.push_back({s_id.get(sel_rows[s]), c, m, a, sel_rows[s]});
        }
        auto cmp = [](const Row& x, const Row& y) {
            if (x.n_anom != y.n_anom) return x.n_anom > y.n_anom;
            if (x.cost != y.cost) return x.cost > y.cost;
            return x.sid < y.sid;
        };
        size_t k = std::min<size_t>(25, rows.size());
        std::partial_sort(rows.begin(), rows.begin() + k, rows.end(), cmp);
        std::string buf;
        char tmp[64];
        for (size_t i = 0; i < k; i++) {
            const Row& r = rows[i];
            buf.append(tmp, format_int(r.sid, tmp) - tmp); buf += '|';
            buf.append(s_name.str(r.srow)); buf += '|';
            buf.append(tmp, format_int(r.n_service, tmp) - tmp); buf += '|';
            buf.append(tmp, format_decimal(r.cost, tmp) - tmp); buf += '|';
            buf.append(tmp, format_int(r.n_anom, tmp) - tmp); buf += '\n';
        }
        fwrite(buf.data(), 1, buf.size(), stdout);
    }
    return 0;
}
