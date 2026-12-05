#include "store.h"
#include <map>
#include <unordered_map>
using namespace agentdb;

[[noreturn]] static void violated(const char* w) { fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", w); exit(3); }

static bool parse_date(const char* s, int64_t& d) {
    if (strlen(s) != 10 || s[4] != '-' || s[7] != '-') return false;
    d = date(s); return true;
}

struct Agg { int64_t month; uint32_t reg; uint64_t cnt; __int128 pw, fl; };

int main(int argc, char** argv) {
    if (argc < 6) { fprintf(stderr, "usage: query <store> <threads> <state> <d1> <d2>\n"); return 2; }
    std::string dir = argv[1];
    int T = std::max(1, atoi(argv[2]));
    std::string st_s = argv[3];
    int64_t d1, d2;
    if (!parse_date(argv[4], d1) || !parse_date(argv[5], d2)) violated("bad date parameter");

    Store st = Store::open(dir);
    const Table &R = st.table("reading"), &P = st.table("pump"), &S = st.table("site");
    const Column &r_pump = R.col("r_pump"), &r_day = R.col("r_day"), &r_state = R.col("r_state"),
                 &r_power = R.col("r_power"), &r_flow = R.col("r_flow");
    const Column &p_id = P.col("p_id"), &p_site = P.col("p_site"), &s_id = S.col("s_id"), &s_region = S.col("s_region");
    if (r_state.enc != Enc::Char1) violated("r_state not char1");

    // ---- region codes: sorted distinct region strings -> code ----
    std::vector<std::string> regname;
    std::vector<uint32_t> region_of_site_row(S.rows);
    if (s_region.enc == Enc::Dict) {
        fprintf(stderr, "PATH s_region_dict=fast\n");
        for (uint32_t c = 0; c < s_region.dict_size; c++) regname.emplace_back(s_region.dict_entry(c));
        for (uint64_t i = 0; i < S.rows; i++) region_of_site_row[i] = s_region.code(i);
    } else {
        fprintf(stderr, "PATH s_region_dict=general\n");
        std::map<std::string, uint32_t> m;
        for (uint64_t i = 0; i < S.rows; i++) m.emplace(std::string(s_region.str(i)), 0);
        uint32_t k = 0;
        for (auto& kv : m) { kv.second = k++; regname.push_back(kv.first); }
        for (uint64_t i = 0; i < S.rows; i++) region_of_site_row[i] = m[std::string(s_region.str(i))];
    }
    const uint32_t NREG = (uint32_t)std::max<size_t>(1, regname.size());

    // ---- site id -> region ----
    std::unordered_map<int64_t, uint64_t> site_hash;
    if (s_id.dense) fprintf(stderr, "PATH s_id_dense=fast\n");
    else {
        fprintf(stderr, "PATH s_id_dense=general\n");
        for (uint64_t i = 0; i < S.rows; i++) site_hash[s_id.get(i)] = i;
    }
    auto site_row = [&](int64_t sid) -> uint64_t {
        if (s_id.dense) { int64_t r = sid - s_id.base; if (r < 0 || (uint64_t)r >= S.rows) violated("dangling p_site"); return (uint64_t)r; }
        auto it = site_hash.find(sid); if (it == site_hash.end()) violated("dangling p_site"); return it->second;
    };

    // ---- pump value -> region, as an array indexed by (r_pump stored value) when possible ----
    // array over r_pump logical range [r_pump.min, r_pump.max]
    const int64_t span = R.rows ? r_pump.max - r_pump.min + 1 : 0;
    const bool pump_arr = span <= (int64_t)1 << 28;
    std::vector<uint16_t> reg_by_pump;  // index: pump value - r_pump.min
    std::unordered_map<int64_t, uint32_t> reg_hash;
    if (NREG > 65535) violated("too many regions");
    std::vector<uint16_t> reg_of_prow(P.rows);
    for (uint64_t i = 0; i < P.rows; i++) reg_of_prow[i] = (uint16_t)region_of_site_row[site_row(p_site.get(i))];
    if (pump_arr) {
        fprintf(stderr, "PATH r_pump_span_small=fast\n");
        reg_by_pump.assign(std::max<int64_t>(span, 1), 0xFFFF);
        for (uint64_t i = 0; i < P.rows; i++) {
            int64_t v = p_id.get(i) - r_pump.min;
            if (v >= 0 && v < span) reg_by_pump[v] = reg_of_prow[i];
        }
    } else {
        fprintf(stderr, "PATH r_pump_span_small=general\n");
        for (uint64_t i = 0; i < P.rows; i++) reg_hash[p_id.get(i)] = reg_of_prow[i];
    }

    // ---- state ----
    std::vector<Agg> out;
    bool empty = st_s.size() != 1 || R.rows == 0 || d1 >= d2;
    uint8_t sb = empty ? 0 : (uint8_t)st_s[0];
    if (!empty && r_state.counts && r_state.counts[sb] == 0) empty = true;

    if (!empty) {
        // row range
        uint64_t lo = 0, hi = R.rows;
        bool sorted = !R.sort_key.empty() && R.sort_key[0] == "r_day" && r_day.sorted;
        if (sorted) {
            fprintf(stderr, "PATH r_day_sorted=fast\n");
            lo = r_day.lower_bound_row(d1);
            hi = r_day.lower_bound_row(d2);
        } else fprintf(stderr, "PATH r_day_sorted=general\n");
        int64_t dlo = std::max(d1, r_day.min), dhi = std::min(d2 - 1, r_day.max);  // inclusive
        if (lo < hi && dlo <= dhi) {
            // month index lookup over [dlo, dhi]
            Ymd a = civil_from_days(dlo);
            int64_t m0 = (int64_t)a.y * 12 + (a.m - 1);
            // pieces: (begin, end, month) ; in sorted case split at month starts
            struct Piece { uint64_t b, e; int64_t mon; };
            std::vector<Piece> pieces;
            const uint64_t CH = 32768;
            if (sorted) {
                int64_t mon = m0;
                uint64_t cur = lo;
                while (cur < hi) {
                    int64_t nm = mon + 1;
                    int64_t ny = nm >= 0 ? nm / 12 : (nm - 11) / 12;
                    int64_t nd = days_from_civil(ny, (unsigned)(nm - ny * 12) + 1, 1);
                    uint64_t end = std::min(hi, nd > dhi ? hi : r_day.lower_bound_row(nd));
                    for (uint64_t b = cur; b < end; b += CH) pieces.push_back({b, std::min(end, b + CH), mon});
                    cur = end; mon = nm;
                }
            } else {
                for (uint64_t b = lo; b < hi; b += CH) pieces.push_back({b, std::min(hi, b + CH), -1});
            }
            // month-of-day table for general path
            std::vector<int32_t> mon_of;
            if (!sorted) {
                if (dhi - dlo > 100000000) violated("date span too large");
                mon_of.resize(dhi - dlo + 1);
                for (int64_t d = dlo; d <= dhi; d++) { Ymd c = civil_from_days(d); mon_of[d - dlo] = (int32_t)((int64_t)c.y * 12 + c.m - 1 - m0); }
            }
            std::vector<std::vector<Agg>> tout(T);
            std::vector<std::vector<uint64_t>> scr(T, std::vector<uint64_t>(3 * (size_t)NREG));
            const uint8_t* state = (const uint8_t*)r_state.data;
            parallel_for(pieces.size(), T, [&](size_t pi, int tid) {
                const Piece pc = pieces[pi];
                // local accum: sorted -> per region; general -> map keyed (month, region)
                if (sorted) {
                    uint64_t* cnt = scr[tid].data(); int64_t* pw = (int64_t*)cnt + NREG; int64_t* fl = pw + NREG;
                    memset(cnt, 0, 3 * NREG * sizeof(uint64_t));
                    r_pump.visit([&](auto pump) { r_power.visit([&](auto power) { r_flow.visit([&](auto flow) {
                        for (uint64_t i = pc.b; i < pc.e; i++) {
                            if (state[i] != sb) continue;
                            int64_t pv = r_pump.base + (int64_t)pump[i];
                            uint32_t g;
                            if (pump_arr) { g = reg_by_pump[pv - r_pump.min]; if (g == 0xFFFF) violated("dangling r_pump"); }
                            else { auto it = reg_hash.find(pv); if (it == reg_hash.end()) violated("dangling r_pump"); g = it->second; }
                            cnt[g]++; pw[g] += (int64_t)power[i]; fl[g] += (int64_t)flow[i];
                        }
                    }); }); });
                    for (uint32_t g = 0; g < NREG; g++) if (cnt[g])
                        tout[tid].push_back({pc.mon, g, cnt[g], (__int128)pw[g] + (__int128)r_power.base * cnt[g],
                                             (__int128)fl[g] + (__int128)r_flow.base * cnt[g]});
                } else {
                    std::unordered_map<uint64_t, Agg> loc;
                    r_pump.visit([&](auto pump) { r_power.visit([&](auto power) { r_flow.visit([&](auto flow) { r_day.visit([&](auto day) {
                        for (uint64_t i = pc.b; i < pc.e; i++) {
                            if (state[i] != sb) continue;
                            int64_t d = r_day.base + (int64_t)day[i];
                            if (d < d1 || d >= d2) continue;
                            int64_t pv = r_pump.base + (int64_t)pump[i];
                            uint32_t g;
                            if (pump_arr) { g = reg_by_pump[pv - r_pump.min]; if (g == 0xFFFF) violated("dangling r_pump"); }
                            else { auto it = reg_hash.find(pv); if (it == reg_hash.end()) violated("dangling r_pump"); g = it->second; }
                            int64_t mon = m0 + mon_of[d - dlo];
                            Agg& A = loc[(uint64_t)(mon - m0) * NREG + g];
                            A.month = mon; A.reg = g; A.cnt++;
                            A.pw += r_power.base + (int64_t)power[i]; A.fl += r_flow.base + (int64_t)flow[i];
                        }
                    }); }); }); });
                    for (auto& kv : loc) tout[tid].push_back(kv.second);
                }
            });
            // merge
            std::map<std::pair<uint32_t, int64_t>, Agg> res;
            for (auto& v : tout) for (auto& x : v) {
                auto it = res.find({x.reg, x.month});
                if (it == res.end()) res.emplace(std::make_pair(x.reg, x.month), x);
                else { it->second.cnt += x.cnt; it->second.pw += x.pw; it->second.fl += x.fl; }
            }
            for (auto& kv : res) out.push_back(kv.second);
        }
    } else fprintf(stderr, "PATH r_day_sorted=%s\n", (!R.sort_key.empty() && R.sort_key[0] == "r_day" && r_day.sorted) ? "fast" : "general");

    std::string buf;
    char tmp[128];
    for (auto& a : out) {
        buf.append(regname[a.reg]);
        int64_t y = a.month >= 0 ? a.month / 12 : (a.month - 11) / 12;
        int64_t m = a.month - y * 12 + 1;
        // power sum (int128)
        __int128 p = a.pw; bool neg = p < 0; unsigned __int128 u = neg ? -(unsigned __int128)p : p;
        char pb[48]; int n = 0; do { pb[n++] = '0' + (int)(u % 10); u /= 10; } while (u);
        std::string ps = neg ? "-" : ""; while (n) ps += pb[--n];
        long double avg = (long double)a.fl / ((long double)a.cnt * 100.0L);
        snprintf(tmp, sizeof tmp, "|%lld|%lld|%llu|", (long long)y, (long long)m, (unsigned long long)a.cnt);
        buf.append(tmp); buf.append(ps);
        snprintf(tmp, sizeof tmp, "|%.17g\n", (double)avg);
        buf.append(tmp);
    }
    fwrite(buf.data(), 1, buf.size(), stdout);
    return 0;
}
