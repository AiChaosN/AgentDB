// U4: per pump of one site and day in [d2,d3): count, avg flow, max pressure, sum power.
#include "store.h"
#include <cstdio>
#include <cstring>
#include <vector>
#include <unordered_map>
#include <algorithm>
#include <thread>
using namespace agentdb;

static bool parse_i64(const char* s, int64_t& v) {
    while (*s == ' ') s++;
    bool neg = false; if (*s == '+' || *s == '-') { neg = *s == '-'; s++; }
    if (!*s) return false;
    __int128 x = 0;
    for (; *s; s++) { if (*s == ' ') break; if (*s < '0' || *s > '9') return false; x = x * 10 + (*s - '0'); if (x > ((__int128)1 << 64)) return false; }
    while (*s == ' ') s++;
    if (*s) return false;
    if (neg) x = -x;
    if (x > INT64_MAX || x < INT64_MIN) return false;
    v = (int64_t)x; return true;
}
static bool parse_date(const char* s, int64_t& d) {
    int y = 0, m = 0, dd = 0; char c;
    if (sscanf(s, "%d-%d-%d%c", &y, &m, &dd, &c) != 3) return false;
    d = days_from_civil(y, (unsigned)m, (unsigned)dd); return true;
}

struct Rec { uint64_t key; int64_t flow, pres, pow; };

int main(int argc, char** argv) {
    if (argc < 6) { fprintf(stderr, "usage: query <store> <threads> <site> <d1> <d2>\n"); return 2; }
    int T = std::max(1, atoi(argv[2]));
    int64_t site, d2, d3;
    std::string out;
    if (!parse_i64(argv[3], site) || !parse_date(argv[4], d2) || !parse_date(argv[5], d3)) {
        fprintf(stderr, "bad parameter\n"); return 2;
    }
    Store st = Store::open(argv[1]);
    const Table &R = st.table("reading"), &P = st.table("pump");
    const Column &r_pump = R.col("r_pump"), &r_day = R.col("r_day"), &r_flow = R.col("r_flow"),
                 &r_pres = R.col("r_pressure"), &r_pow = R.col("r_power");
    const Column &p_id = P.col("p_id"), &p_site = P.col("p_site");

    bool day_sorted = !R.sort_key.empty() && R.sort_key[0] == "r_day" && r_day.sorted;
    fprintf(stderr, "PATH reading_sorted_by_day=%s\n", day_sorted ? "fast" : "general");

    // pumps of the site, sorted by p_id
    std::vector<int64_t> pids;
    for (uint64_t i = 0; i < P.rows; i++) if (p_site.get(i) == site) pids.push_back(p_id.get(i));
    std::sort(pids.begin(), pids.end());
    // day range clamped to data
    int64_t lo_d = std::max(d2, r_day.min), hi_d = std::min(d3 - 1, r_day.max);
    if (pids.empty() || R.rows == 0 || lo_d > hi_d) { fprintf(stderr, "PATH r_pump_lut=fast\n"); return 0; }
    uint64_t np = pids.size(), nd = (uint64_t)(hi_d - lo_d + 1);

    // lookup pump value -> local index
    int64_t span = r_pump.max - r_pump.min;
    bool use_lut = span < (int64_t(1) << 27);
    fprintf(stderr, "PATH r_pump_lut=%s\n", use_lut ? "fast" : "general");
    std::vector<int32_t> lut;
    std::unordered_map<int64_t, int32_t> hmap;
    int64_t soff = r_pump.min - r_pump.base;   // stored value of r_pump.min
    if (use_lut) {
        lut.assign((size_t)span + 1, -1);
        for (uint64_t k = 0; k < np; k++) if (pids[k] >= r_pump.min && pids[k] <= r_pump.max) lut[pids[k] - r_pump.min] = (int32_t)k;
    } else {
        for (uint64_t k = 0; k < np; k++) hmap[pids[k]] = (int32_t)k;
    }

    uint64_t lo, hi;
    if (day_sorted) { lo = r_day.lower_bound_row(lo_d); hi = r_day.upper_bound_row(hi_d); }
    else { lo = 0; hi = R.rows; }
    if (lo >= hi) return 0;

    uint64_t G = np * nd;
    const uint64_t DENSE_MAX = 1ull << 24;
    int nth = (int)std::min<uint64_t>((uint64_t)T, std::max<uint64_t>(1, (hi - lo) / 131072));
    // Mode: dense shared array with disjoint day partitions (sorted), dense per-thread (unsorted, small G), or sort.
    int mode;
    if (G <= DENSE_MAX && (day_sorted || nth == 1)) mode = 0;
    else if (!day_sorted && G * (uint64_t)nth <= DENSE_MAX) mode = 1;
    else mode = 2;
    fprintf(stderr, "PATH dense_groups=%s\n", mode == 0 ? "fast" : "general");

    // partitions
    std::vector<uint64_t> cut(nth + 1);
    cut[0] = lo; cut[nth] = hi;
    for (int t = 1; t < nth; t++) {
        uint64_t c = lo + (hi - lo) * t / nth;
        if (mode == 0 && nth > 1) { int64_t dv = r_day.get(c); c = r_day.lower_bound_row(dv); }
        cut[t] = std::max(c, cut[t - 1]);
    }
    int nacc = (mode == 1) ? nth : 1;
    std::vector<std::vector<int64_t>> CNT(nacc), FS(nacc), PM(nacc), WS(nacc);
    if (mode != 2) {
        for (int a = 0; a < nacc; a++) { CNT[a].assign(G, 0); FS[a].assign(G, 0); PM[a].assign(G, INT64_MIN); WS[a].assign(G, 0); }
    }
    std::vector<std::vector<Rec>> recs(mode == 2 ? nth : 0);

    auto work = [&](int t) {
        int a = (mode == 1) ? t : 0;
        int64_t* cnt = mode != 2 ? CNT[a].data() : nullptr; int64_t* fs = mode != 2 ? FS[a].data() : nullptr;
        int64_t* pm = mode != 2 ? PM[a].data() : nullptr;   int64_t* ws = mode != 2 ? WS[a].data() : nullptr;
        const uint64_t CH = 65536;
        std::vector<uint32_t> mrow; std::vector<uint64_t> mg;
        mrow.reserve(1024); mg.reserve(1024);
        std::vector<int64_t> tf, tp, tw;
        for (uint64_t b = cut[t]; b < cut[t + 1]; b += CH) {
            uint64_t e = std::min(cut[t + 1], b + CH);
            mrow.clear(); mg.clear();
            r_pump.visit([&](auto p) {
                if (use_lut) {
                    const int32_t* L = lut.data();
                    for (uint64_t i = b; i < e; i++) {
                        int32_t l = L[(int64_t)p[i] - soff];
                        if (l >= 0) { mrow.push_back((uint32_t)(i - b)); mg.push_back((uint64_t)l); }
                    }
                } else {
                    for (uint64_t i = b; i < e; i++) {
                        auto it = hmap.find(r_pump.base + (int64_t)p[i]);
                        if (it != hmap.end()) { mrow.push_back((uint32_t)(i - b)); mg.push_back((uint64_t)it->second); }
                    }
                }
            });
            size_t m = mrow.size();
            if (!m) continue;
            // day -> group key; drop rows out of the day range (general path)
            size_t w = 0;
            r_day.visit([&](auto p) {
                for (size_t k = 0; k < m; k++) {
                    int64_t d = r_day.base + (int64_t)p[b + mrow[k]];
                    if (d < lo_d || d > hi_d) continue;
                    mrow[w] = mrow[k]; mg[w] = mg[k] * nd + (uint64_t)(d - lo_d); w++;
                }
            });
            m = w;
            if (!m) continue;
            if (mode != 2) {
                r_flow.visit([&](auto p) { for (size_t k = 0; k < m; k++) { uint64_t g = mg[k]; cnt[g]++; fs[g] += r_flow.base + (int64_t)p[b + mrow[k]]; } });
                r_pres.visit([&](auto p) { for (size_t k = 0; k < m; k++) { uint64_t g = mg[k]; int64_t v = r_pres.base + (int64_t)p[b + mrow[k]]; if (v > pm[g]) pm[g] = v; } });
                r_pow.visit([&](auto p) { for (size_t k = 0; k < m; k++) { ws[mg[k]] += r_pow.base + (int64_t)p[b + mrow[k]]; } });
            } else {
                auto& V = recs[t]; size_t o = V.size(); V.resize(o + m);
                for (size_t k = 0; k < m; k++) V[o + k].key = mg[k];
                r_flow.visit([&](auto p) { for (size_t k = 0; k < m; k++) V[o + k].flow = r_flow.base + (int64_t)p[b + mrow[k]]; });
                r_pres.visit([&](auto p) { for (size_t k = 0; k < m; k++) V[o + k].pres = r_pres.base + (int64_t)p[b + mrow[k]]; });
                r_pow.visit([&](auto p) { for (size_t k = 0; k < m; k++) V[o + k].pow = r_pow.base + (int64_t)p[b + mrow[k]]; });
            }
        }
    };
    if (nth == 1) work(0);
    else { std::vector<std::thread> th; for (int t = 1; t < nth; t++) th.emplace_back(work, t); work(0); for (auto& x : th) x.join(); }

    std::string buf; buf.reserve(1 << 16);
    char line[256];
    auto emit = [&](uint64_t g, int64_t c, int64_t f, int64_t pmx, int64_t wsum) {
        char* o = line;
        o = format_int(pids[g / nd], o); *o++ = '|';
        o = format_date(lo_d + (int64_t)(g % nd), o); *o++ = '|';
        o = format_int(c, o); *o++ = '|';
        o += snprintf(o, 64, "%.17g", (double)f / (double)c / 100.0); *o++ = '|';
        o = format_decimal(pmx, o); *o++ = '|';
        o = format_int(wsum, o); *o++ = '\n';
        buf.append(line, o - line);
        if (buf.size() > (1 << 16) - 256) { fwrite(buf.data(), 1, buf.size(), stdout); buf.clear(); }
    };
    if (mode != 2) {
        for (int a = 1; a < nacc; a++)
            for (uint64_t g = 0; g < G; g++) if (CNT[a][g]) {
                CNT[0][g] += CNT[a][g]; FS[0][g] += FS[a][g]; WS[0][g] += WS[a][g]; PM[0][g] = std::max(PM[0][g], PM[a][g]);
            }
        for (uint64_t g = 0; g < G; g++) if (CNT[0][g]) emit(g, CNT[0][g], FS[0][g], PM[0][g], WS[0][g]);
    } else {
        std::vector<Rec> all;
        for (auto& v : recs) { all.insert(all.end(), v.begin(), v.end()); std::vector<Rec>().swap(v); }
        std::sort(all.begin(), all.end(), [](const Rec& x, const Rec& y) { return x.key < y.key; });
        for (size_t i = 0; i < all.size();) {
            size_t j = i; int64_t c = 0, f = 0, pmx = INT64_MIN, wsum = 0;
            while (j < all.size() && all[j].key == all[i].key) { c++; f += all[j].flow; wsum += all[j].pow; pmx = std::max(pmx, all[j].pres); j++; }
            emit(all[i].key, c, f, pmx, wsum); i = j;
        }
    }
    fwrite(buf.data(), 1, buf.size(), stdout);
    return 0;
}
