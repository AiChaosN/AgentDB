#include "store.h"
#include <unordered_map>
#include <cmath>
using namespace agentdb;

struct Ent { int64_t pid; int64_t day; uint64_t n; int64_t flow; int64_t pmax; int64_t power; };

static bool parse_date(const char* s, int64_t& out) {
    // YYYY-MM-DD (allow 1+ digit fields), validated
    int64_t y = 0, m = 0, d = 0; int ny = 0, nm = 0, nd = 0; const char* p = s;
    while (*p == ' ') p++;
    while (*p >= '0' && *p <= '9') { y = y * 10 + (*p - '0'); p++; ny++; if (ny > 6) return false; }
    if (*p++ != '-' || !ny) return false;
    while (*p >= '0' && *p <= '9') { m = m * 10 + (*p - '0'); p++; nm++; if (nm > 2) return false; }
    if (*p++ != '-' || !nm) return false;
    while (*p >= '0' && *p <= '9') { d = d * 10 + (*p - '0'); p++; nd++; if (nd > 2) return false; }
    while (*p == ' ') p++;
    if (*p || !nd || m < 1 || m > 12 || d < 1) return false;
    static const int md[] = {31,28,31,30,31,30,31,31,30,31,30,31};
    bool leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    if (d > md[m - 1] + (m == 2 && leap)) return false;
    out = days_from_civil(y, (unsigned)m, (unsigned)d);
    return true;
}

int main(int argc, char** argv) {
    if (argc < 6) { fprintf(stderr, "usage: query <store> <threads> <site> <d1> <d2>\n"); return 2; }
    int T = std::max(1, atoi(argv[2]));
    errno = 0; char* endp;
    long long site = strtoll(argv[3], &endp, 10);
    if (argv[3][0] == 0 || *endp || errno) { fprintf(stderr, "invalid BIGINT: %s\n", argv[3]); return 1; }
    int64_t d1, d2;
    if (!parse_date(argv[4], d1)) { fprintf(stderr, "invalid date: %s\n", argv[4]); return 1; }
    if (!parse_date(argv[5], d2)) { fprintf(stderr, "invalid date: %s\n", argv[5]); return 1; }

    Store st = Store::open(argv[1]);
    const Table &R = st.table("reading"), &P = st.table("pump");
    const Column &p_id = P.col("p_id"), &p_site = P.col("p_site");
    const Column &r_pump = R.col("r_pump"), &r_day = R.col("r_day"), &r_flow = R.col("r_flow"),
                 &r_pres = R.col("r_pressure"), &r_power = R.col("r_power");

    // pumps of the site
    std::vector<uint64_t> prow;
    if (P.rows && site >= p_site.min && site <= p_site.max) {
        uint64_t target = (uint64_t)(site - p_site.base);
        p_site.visit([&](auto p) { for (uint64_t i = 0; i < P.rows; i++) if ((uint64_t)p[i] == target) prow.push_back(i); });
    }
    // local index sorted by p_id
    std::sort(prow.begin(), prow.end(), [&](uint64_t a, uint64_t b) { return p_id.get(a) < p_id.get(b); });
    int K = (int)prow.size();
    std::vector<int64_t> pidv(K);
    for (int k = 0; k < K; k++) pidv[k] = p_id.get(prow[k]);

    std::string out;

    bool sorted = r_day.sorted;
    fprintf(stderr, "PATH r_day_sorted=%s\n", sorted ? "fast" : "general");
    if (K == 0 || d1 >= d2 || R.rows == 0) { return 0; }

    // map r_pump stored value -> local idx (int32, -1 if not in site)
    // index domain: stored value of r_pump, i.e. r_pump.base + p[i] -> pump key; we index by key - kmin
    int64_t kmin = r_pump.min, kmax = r_pump.max;
    std::vector<int32_t> lmap;
    std::unordered_map<int64_t, int32_t> hmap;
    bool use_arr = (uint64_t)(kmax - kmin) < (1ull << 27);
    if (use_arr) {
        lmap.assign((size_t)(kmax - kmin + 1), -1);
        for (int k = 0; k < K; k++) if (pidv[k] >= kmin && pidv[k] <= kmax) lmap[pidv[k] - kmin] = k;
    } else {
        for (int k = 0; k < K; k++) hmap[pidv[k]] = k;
    }

    auto lookup = [&](int64_t key) -> int32_t {
        if (use_arr) return lmap[key - kmin];
        auto it = hmap.find(key); return it == hmap.end() ? -1 : it->second;
    };

    uint64_t lo = 0, hi = R.rows;
    if (sorted) { lo = r_day.lower_bound_row(d1); hi = r_day.lower_bound_row(d2); }
    if (lo >= hi) return 0;
    uint64_t nrows = hi - lo;
    const uint64_t CH = 32768;
    uint64_t nch = (nrows + CH - 1) / CH;
    int TT = (int)std::min<uint64_t>((uint64_t)T, nch);
    std::vector<std::vector<Ent>> res(nch);

    parallel_for(nch, TT, [&](size_t c, int) {
        uint64_t b = lo + c * CH, e = std::min(hi, b + CH);
        std::vector<Ent>& o = res[c];
        r_pump.visit([&](auto pp) { r_day.visit([&](auto dp) { r_flow.visit([&](auto fp) {
        r_pres.visit([&](auto prp) { r_power.visit([&](auto pwp) {
            if (sorted) {
                std::vector<Ent> acc(K);
                std::vector<int32_t> touched; touched.reserve(K);
                int64_t curday = INT64_MIN;
                auto flush = [&]() {
                    for (int32_t k : touched) { o.push_back(acc[k]); acc[k].n = 0; }
                    touched.clear();
                };
                for (uint64_t i = b; i < e; i++) {
                    int32_t k = lookup(r_pump.base + (int64_t)pp[i]);
                    if (k < 0) continue;
                    int64_t day = r_day.base + (int64_t)dp[i];
                    if (day != curday) { flush(); curday = day; }
                    Ent& a = acc[k];
                    int64_t f = r_flow.base + (int64_t)fp[i], pr = r_pres.base + (int64_t)prp[i],
                            pw = r_power.base + (int64_t)pwp[i];
                    if (a.n == 0) { touched.push_back(k); a = Ent{pidv[k], day, 1, f, pr, pw}; }
                    else { a.n++; a.flow += f; if (pr > a.pmax) a.pmax = pr; a.power += pw; }
                }
                flush();
            } else {
                std::unordered_map<uint64_t, size_t> m;
                for (uint64_t i = b; i < e; i++) {
                    int64_t day = r_day.base + (int64_t)dp[i];
                    if (day < d1 || day >= d2) continue;
                    int32_t k = lookup(r_pump.base + (int64_t)pp[i]);
                    if (k < 0) continue;
                    int64_t f = r_flow.base + (int64_t)fp[i], pr = r_pres.base + (int64_t)prp[i],
                            pw = r_power.base + (int64_t)pwp[i];
                    uint64_t key = ((uint64_t)k << 32) ^ (uint64_t)(uint32_t)(day - d1);
                    auto it = m.find(key);
                    if (it == m.end()) { m.emplace(key, o.size()); o.push_back(Ent{pidv[k], day, 1, f, pr, pw}); }
                    else { Ent& a = o[it->second]; a.n++; a.flow += f; if (pr > a.pmax) a.pmax = pr; a.power += pw; }
                }
            }
        }); }); }); }); });
    });

    std::vector<Ent> all;
    for (auto& v : res) all.insert(all.end(), v.begin(), v.end());
    std::sort(all.begin(), all.end(), [](const Ent& a, const Ent& b) { return a.pid != b.pid ? a.pid < b.pid : a.day < b.day; });
    out.reserve(all.size() * 64);
    char buf[128];
    for (size_t i = 0; i < all.size();) {
        Ent a = all[i]; size_t j = i + 1;
        while (j < all.size() && all[j].pid == a.pid && all[j].day == a.day) {
            a.n += all[j].n; a.flow += all[j].flow; a.pmax = std::max(a.pmax, all[j].pmax); a.power += all[j].power; j++;
        }
        i = j;
        char* p = buf;
        p = format_int(a.pid, p); *p++ = '|';
        p = format_date(a.day, p); *p++ = '|';
        p = format_int((int64_t)a.n, p); *p++ = '|';
        double avg = (double)a.flow / ((double)a.n * 100.0);
        int len = snprintf(p, 40, "%.15g", avg);
        if (strtod(p, nullptr) != avg) len = snprintf(p, 40, "%.17g", avg);
        p += len; *p++ = '|';
        p = format_decimal(a.pmax, p); *p++ = '|';
        p = format_int(a.power, p); *p++ = '\n';
        out.append(buf, p - buf);
    }
    fwrite(out.data(), 1, out.size(), stdout);
    return 0;
}
