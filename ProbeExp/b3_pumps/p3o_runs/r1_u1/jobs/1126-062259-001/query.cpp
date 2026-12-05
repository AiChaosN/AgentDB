#include "store.h"
#include <cstdio>
#include <cstring>
#include <algorithm>
#include <unordered_map>
#include <map>
#include <thread>
using namespace agentdb;

struct Agg { int64_t cnt = 0, pw = 0, fl = 0; };

static bool parse_date(const char* s, int64_t& d) {
    int y, m, dd; char c1, c2;
    if (sscanf(s, "%d%c%d%c%d", &y, &c1, &m, &c2, &dd) != 5 || c1 != '-' || c2 != '-') return false;
    d = days_from_civil(y, m, dd); return true;
}

int main(int argc, char** argv) {
    if (argc < 6) { fprintf(stderr, "usage: query <store> <threads> <state> <d1> <d2>\n"); return 2; }
    int T = std::max(1, atoi(argv[2]));
    std::string state = argv[3];
    int64_t d1, d2;
    if (!parse_date(argv[4], d1) || !parse_date(argv[5], d2)) { fprintf(stderr, "bad date\n"); return 2; }
    Store st = Store::open(argv[1]);
    const Table &R = st.table("reading"), &P = st.table("pump"), &S = st.table("site");
    const Column &r_day = R.col("r_day"), &r_pump = R.col("r_pump"), &r_state = R.col("r_state"),
                 &r_flow = R.col("r_flow"), &r_power = R.col("r_power");
    const Column &p_id = P.col("p_id"), &p_site = P.col("p_site"), &s_id = S.col("s_id"), &s_region = S.col("s_region");

    // ---- region ranks per site (works for Dict and Plain) ----
    std::vector<std::string> regions;
    std::vector<int32_t> site_reg(S.rows);
    if (s_region.enc == Enc::Dict) {
        fprintf(stderr, "PATH s_region_dict=fast\n");
        for (uint32_t c = 0; c < s_region.dict_size; c++) regions.emplace_back(s_region.dict_entry(c));
        for (uint64_t i = 0; i < S.rows; i++) site_reg[i] = (int32_t)s_region.code(i);
    } else {
        fprintf(stderr, "PATH s_region_dict=general\n");
        std::map<std::string, int32_t> m;
        for (uint64_t i = 0; i < S.rows; i++) m.emplace(std::string(s_region.str(i)), 0);
        for (auto& kv : m) { kv.second = (int32_t)regions.size(); regions.push_back(kv.first); }
        for (uint64_t i = 0; i < S.rows; i++) site_reg[i] = m[std::string(s_region.str(i))];
    }
    // ---- site value -> region ----
    std::unordered_map<int64_t, int32_t> site_map;
    bool sdense = s_id.dense;
    fprintf(stderr, "PATH s_id_dense=%s\n", sdense ? "fast" : "general");
    if (!sdense) for (uint64_t i = 0; i < S.rows; i++) site_map[s_id.get(i)] = site_reg[i];
    auto region_of_site = [&](int64_t sv) -> int32_t {
        if (sdense) { int64_t r = sv - s_id.base; if (r < 0 || (uint64_t)r >= S.rows) return -1; return site_reg[r]; }
        auto it = site_map.find(sv); return it == site_map.end() ? -1 : it->second;
    };
    std::vector<int32_t> pump_reg(P.rows);
    for (uint64_t i = 0; i < P.rows; i++) pump_reg[i] = region_of_site(p_site.get(i));
    bool pdense = p_id.dense;
    fprintf(stderr, "PATH p_id_dense=%s\n", pdense ? "fast" : "general");
    std::unordered_map<int64_t, int32_t> pump_map;
    if (!pdense) for (uint64_t i = 0; i < P.rows; i++) pump_map[p_id.get(i)] = pump_reg[i];
    auto region_of_pump = [&](int64_t pv) -> int32_t {
        if (pdense) { int64_t r = pv - p_id.base; if (r < 0 || (uint64_t)r >= P.rows) return -1; return pump_reg[r]; }
        auto it = pump_map.find(pv); return it == pump_map.end() ? -1 : it->second;
    };

    // ---- filters ----
    bool empty = state.size() != 1 || R.rows == 0;
    uint8_t sb = empty ? 0 : (uint8_t)state[0];
    if (!empty && r_state.enc == Enc::Char1 && r_state.counts && r_state.counts[sb] == 0) empty = true;
    int64_t lo_d = std::max(d1, r_day.min), hi_d = std::min(d2 - 1, r_day.max); // inclusive
    if (lo_d > hi_d) empty = true;
    if (r_state.enc != Enc::Char1) { fprintf(stderr, "ASSUMPTION VIOLATED: r_state not char1\n"); return 3; }
    if (empty) { fprintf(stderr, "PATH r_day_sorted=%s\n", r_day.sorted ? "fast" : "general"); return 0; }

    uint64_t rb = 0, re = R.rows;
    if (r_day.sorted) {
        fprintf(stderr, "PATH r_day_sorted=fast\n");
        rb = r_day.lower_bound_row(lo_d); re = r_day.lower_bound_row(hi_d + 1);
    } else fprintf(stderr, "PATH r_day_sorted=general\n");

    // month index per day in [lo_d, hi_d]
    Ymd y0 = civil_from_days(lo_d), y1 = civil_from_days(hi_d);
    int64_t mbase = (int64_t)y0.y * 12 + (y0.m - 1);
    int64_t nmon = (int64_t)y1.y * 12 + (y1.m - 1) - mbase + 1;
    std::vector<int32_t> mon_of(hi_d - lo_d + 1);
    { int64_t d = lo_d; while (d <= hi_d) { Ymd c = civil_from_days(d); int32_t mi = (int32_t)(c.y * 12LL + c.m - 1 - mbase);
        int64_t nd = days_from_civil(c.m == 12 ? c.y + 1 : c.y, c.m == 12 ? 1 : c.m + 1, 1);
        for (; d <= hi_d && d < nd; d++) mon_of[d - lo_d] = mi; } }

    int64_t nreg = (int64_t)regions.size();
    // pump stored value -> region (fast array if span small)
    int64_t pspan = r_pump.max - r_pump.base + 1;
    bool parr = r_pump.enc != Enc::Seq && pspan > 0 && pspan <= (1LL << 26);
    std::vector<int32_t> preg;
    if (parr) {
        preg.assign(pspan, -1);
        for (int64_t s = std::max<int64_t>(0, r_pump.min - r_pump.base); s < pspan; s++) preg[s] = region_of_pump(r_pump.base + s);
    }
    int64_t ngroups = nreg * nmon;
    bool dense_groups = ngroups * (int64_t)T <= (1LL << 24);
    fprintf(stderr, "PATH dense_groups=%s\n", dense_groups ? "fast" : "general");

    uint64_t nrows = re - rb;
    const uint64_t CH = 65536;
    uint64_t nch = (nrows + CH - 1) / CH;
    int TT = (int)std::min<uint64_t>(T, std::max<uint64_t>(1, nch));
    std::vector<std::vector<Agg>> dag(dense_groups ? TT : 0);
    std::vector<std::unordered_map<int64_t, Agg>> hag(dense_groups ? 0 : TT);
    std::atomic<bool> bad{false};
    const uint8_t* stp = (const uint8_t*)r_state.data;
    int64_t dmin_s = lo_d - r_day.base, dmax_s = hi_d - r_day.base;

    parallel_for(nch, TT, [&](size_t c, int tid) {
        uint64_t b = rb + c * CH, e = std::min(re, b + CH);
        Agg* A = nullptr;
        if (dense_groups) { if (dag[tid].empty()) dag[tid].resize(ngroups); A = dag[tid].data(); }
        r_day.visit([&](auto dp) { r_pump.visit([&](auto pp) { r_power.visit([&](auto wp) { r_flow.visit([&](auto fp) {
            for (uint64_t i = b; i < e; i++) {
                if (stp[i] != sb) continue;
                int64_t ds = (int64_t)dp[i];
                if (ds < dmin_s || ds > dmax_s) continue;
                int32_t g;
                if (parr) g = preg[(int64_t)pp[i]]; else g = region_of_pump(r_pump.base + (int64_t)pp[i]);
                if (g < 0) { bad = true; continue; }
                int64_t key = (int64_t)g * nmon + mon_of[ds - dmin_s];
                Agg& a = dense_groups ? A[key] : hag[tid][key];
                a.cnt++; a.pw += (int64_t)wp[i]; a.fl += (int64_t)fp[i];
            } }); }); }); });
    });
    if (bad) { fprintf(stderr, "ASSUMPTION VIOLATED: foreign key without parent\n"); return 3; }

    std::map<int64_t, Agg> res;
    std::vector<Agg> tot;
    if (dense_groups) {
        tot.resize(ngroups);
        for (auto& v : dag) if (!v.empty()) for (int64_t k = 0; k < ngroups; k++) { tot[k].cnt += v[k].cnt; tot[k].pw += v[k].pw; tot[k].fl += v[k].fl; }
        for (int64_t k = 0; k < ngroups; k++) if (tot[k].cnt) res[k] = tot[k];
    } else {
        for (auto& h : hag) for (auto& kv : h) { Agg& a = res[kv.first]; a.cnt += kv.second.cnt; a.pw += kv.second.pw; a.fl += kv.second.fl; }
    }
    std::string out;
    char buf[64];
    for (auto& kv : res) {
        int64_t g = kv.first / nmon, mi = kv.first % nmon + mbase;
        const Agg& a = kv.second;
        __int128 pw = (__int128)a.pw + (__int128)r_power.base * a.cnt;
        __int128 fl = (__int128)a.fl + (__int128)r_flow.base * a.cnt;
        out += regions[g]; out += '|';
        int64_t yy = mi >= 0 ? mi / 12 : -((-mi + 11) / 12); int64_t mm = mi - yy * 12 + 1;
        out += std::to_string(yy); out += '|'; out += std::to_string(mm); out += '|';
        out += std::to_string(a.cnt); out += '|';
        { // print int128
            __int128 v = pw; bool neg = v < 0; if (neg) v = -v; char t[48]; int n = 0;
            do { t[n++] = char('0' + (int)(v % 10)); v /= 10; } while (v);
            if (neg) out += '-'; while (n) out += t[--n]; }
        out += '|';
        double avg = (double)fl / ((double)a.cnt * 100.0);
        snprintf(buf, sizeof buf, "%.17g", avg); out += buf; out += '\n';
    }
    fwrite(out.data(), 1, out.size(), stdout);
    return 0;
}
