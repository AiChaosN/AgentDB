// U4: per pump & day dashboard of one site.
#include "store.h"
#include <unordered_map>
#include <unordered_set>
using namespace agentdb;

struct Agg { int64_t cnt = 0, flow = 0, press = INT64_MIN; __int128 power = 0; };
struct Out { int32_t k; int64_t day; Agg a; };

static bool parse_i64(const char* s, int64_t& v) {
    if (!*s) return false;
    char* e; errno = 0; long long x = strtoll(s, &e, 10);
    if (*e || errno) return false;
    v = x; return true;
}
static bool parse_date(const char* s, int64_t& d) {
    // YYYY-MM-DD (allow longer years? domain is 4-digit)
    if (strlen(s) != 10 || s[4] != '-' || s[7] != '-') return false;
    for (int i : {0,1,2,3,5,6,8,9}) if (s[i] < '0' || s[i] > '9') return false;
    d = date(s); return true;
}
static void print128(__int128 v, std::string& o) {
    if (v < 0) { o += '-'; v = -v; }
    char t[48]; int n = 0;
    do { t[n++] = char('0' + (int)(v % 10)); v /= 10; } while (v);
    while (n) o += t[--n];
}

int main(int argc, char** argv) {
    if (argc < 6) { fprintf(stderr, "usage: query <store> <threads> <site> <d1> <d2>\n"); return 2; }
    int T = std::max(1, atoi(argv[2]));
    int64_t site, d1, d2;
    if (!parse_i64(argv[3], site) || !parse_date(argv[4], d1) || !parse_date(argv[5], d2)) {
        fprintf(stderr, "invalid parameter\n"); return 2;
    }
    Store st = Store::open(argv[1]);
    const Table &R = st.table("reading"), &P = st.table("pump");
    const Column &p_id = P.col("p_id"), &p_site = P.col("p_site");
    const Column &r_pump = R.col("r_pump"), &r_day = R.col("r_day"), &r_flow = R.col("r_flow"),
                 &r_press = R.col("r_pressure"), &r_power = R.col("r_power");

    // 1. pumps of the site (sorted by p_id; local index k = rank)
    std::vector<int64_t> pids;
    if (P.rows && site >= p_site.min && site <= p_site.max) {
        uint64_t tgt = (uint64_t)(site - p_site.base);
        p_site.visit([&](auto ps) { p_id.visit([&](auto pi) {
            for (uint64_t i = 0; i < P.rows; i++)
                if ((uint64_t)ps[i] == tgt) pids.push_back(p_id.base + (int64_t)pi[i]);
        }); });
    }
    bool pid_sorted = p_id.sorted;
    fprintf(stderr, "PATH p_id_sorted=%s\n", pid_sorted ? "fast" : "general");
    if (!pid_sorted) std::sort(pids.begin(), pids.end());
    const int K = (int)pids.size();

    // 2. reading row range
    bool day_sorted = r_day.sorted;
    fprintf(stderr, "PATH r_day_sorted=%s\n", day_sorted ? "fast" : "general");
    uint64_t lo = 0, hi = 0;
    if (K > 0 && d1 < d2 && R.rows) {
        if (day_sorted) { lo = r_day.lower_bound_row(d1); hi = r_day.lower_bound_row(d2); }
        else if (d1 <= r_day.max && d2 > r_day.min) { lo = 0; hi = R.rows; }
    }
    // 3. pump-id membership: direct bitmap+index over r_pump range if small, else hash map
    int64_t pmin = r_pump.min, pmax = r_pump.max;
    bool direct = (pmax - pmin) < (int64_t)(1 << 26) && K < 65535 * 256;
    fprintf(stderr, "PATH r_pump_range_small=%s\n", direct ? "fast" : "general");
    std::vector<int32_t> kidx;          // direct: value - pmin -> k or -1
    std::unordered_map<int64_t, int32_t> kmap;
    if (hi > lo) {
        if (direct) {
            kidx.assign((size_t)(pmax - pmin + 1), -1);
            for (int k = 0; k < K; k++) if (pids[k] >= pmin && pids[k] <= pmax) kidx[pids[k] - pmin] = k;
        } else {
            for (int k = 0; k < K; k++) kmap[pids[k]] = k;
        }
    }

    // 4. scan: per thread collect matching rows (k,row) then aggregate into hash keyed by (k,day)
    std::vector<Out> outs;
    if (hi > lo) {
        uint64_t n = hi - lo;
        const uint64_t CH = 1 << 16;
        uint64_t nch = (n + CH - 1) / CH;
        int TT = (int)std::min<uint64_t>((uint64_t)T, std::max<uint64_t>(1, n / (1 << 18)));
        std::vector<std::unordered_map<uint64_t, Agg>> maps(TT);   // key = k * 2^40 + (day - dmin)
        int64_t dmin = r_day.min;
        parallel_for(nch, TT, [&](size_t c, int tid) {
            uint64_t b = lo + c * CH, e = std::min(hi, b + CH);
            std::vector<std::pair<uint32_t, int32_t>> hits;   // (row offset, k)
            r_pump.visit([&](auto rp) {
                if (direct) {
                    const int32_t* ki = kidx.data();
                    uint64_t span = (uint64_t)(pmax - pmin);
                    int64_t off = r_pump.base - pmin;
                    for (uint64_t i = b; i < e; i++) {
                        uint64_t v = (uint64_t)((int64_t)rp[i] + off);
                        if (v <= span) { int32_t k = ki[v]; if (k >= 0) hits.push_back({(uint32_t)(i - b), k}); }
                    }
                } else {
                    for (uint64_t i = b; i < e; i++) {
                        auto it = kmap.find(r_pump.base + (int64_t)rp[i]);
                        if (it != kmap.end()) hits.push_back({(uint32_t)(i - b), it->second});
                    }
                }
            });
            auto& m = maps[tid];
            for (auto& h : hits) {
                uint64_t i = b + h.first;
                int64_t day = r_day.get(i);
                if (day < d1 || day >= d2) continue;
                Agg& a = m[((uint64_t)h.second << 40) | (uint64_t)(day - dmin)];
                a.cnt++;
                a.flow += r_flow.get(i);
                int64_t pr = r_press.get(i); if (pr > a.press) a.press = pr;
                a.power += r_power.get(i);
            }
        });
        std::unordered_map<uint64_t, Agg> all;
        for (auto& m : maps) for (auto& kv : m) {
            Agg& a = all[kv.first];
            a.cnt += kv.second.cnt; a.flow += kv.second.flow; a.power += kv.second.power;
            if (kv.second.press > a.press) a.press = kv.second.press;
        }
        outs.reserve(all.size());
        for (auto& kv : all) outs.push_back({(int32_t)(kv.first >> 40), (int64_t)(kv.first & ((1ULL << 40) - 1)) + dmin, kv.second});
        std::sort(outs.begin(), outs.end(), [](const Out& x, const Out& y) { return x.k != y.k ? x.k < y.k : x.day < y.day; });
    }
    std::string o;
    o.reserve(outs.size() * 64 + 16);
    char buf[64];
    for (auto& r : outs) {
        o.append(buf, format_int(pids[r.k], buf) - buf); o += '|';
        o.append(buf, format_date(r.day, buf) - buf); o += '|';
        o.append(buf, format_int(r.a.cnt, buf) - buf); o += '|';
        double avg = (double)r.a.flow / ((double)r.a.cnt * 100.0);
        o.append(buf, snprintf(buf, sizeof buf, "%.17g", avg)); o += '|';
        o.append(buf, format_decimal(r.a.press, buf) - buf); o += '|';
        print128(r.a.power, o); o += '\n';
    }
    fwrite(o.data(), 1, o.size(), stdout);
    return 0;
}
