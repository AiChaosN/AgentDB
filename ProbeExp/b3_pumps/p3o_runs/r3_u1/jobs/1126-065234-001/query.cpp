#include "store.h"
#include <map>
#include <unordered_map>
using namespace agentdb;

static void violated(const char* w) { fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", w); exit(3); }

static bool parse_date(const std::string& s, int64_t& out) {
    // YYYY-MM-DD (optionally more year digits / leading '-')
    int n = (int)s.size();
    if (n < 10) return false;
    int i = 0; bool neg = false;
    if (s[0] == '-') { neg = true; i = 1; }
    int64_t y = 0; int j = i;
    while (j < n && isdigit((unsigned char)s[j])) { y = y * 10 + (s[j] - '0'); j++; }
    if (j - i < 4 || j + 6 != n || s[j] != '-' || s[j + 3] != '-') return false;
    if (!isdigit((unsigned char)s[j+1]) || !isdigit((unsigned char)s[j+2]) || !isdigit((unsigned char)s[j+4]) || !isdigit((unsigned char)s[j+5])) return false;
    unsigned m = (s[j+1]-'0')*10 + (s[j+2]-'0'), d = (s[j+4]-'0')*10 + (s[j+5]-'0');
    if (neg) y = -y;
    out = days_from_civil(y, m, d);
    return true;
}

static char* fmt128(__int128 v, char* o) {
    unsigned __int128 u = v < 0 ? (unsigned __int128)(-v) : (unsigned __int128)v;
    if (v < 0) *o++ = '-';
    char t[48]; int n = 0;
    do { t[n++] = char('0' + (int)(u % 10)); u /= 10; } while (u);
    while (n) *o++ = t[--n];
    return o;
}

struct Part { int64_t month; uint32_t g; int64_t cnt; __int128 e, f; };

int main(int argc, char** argv) {
    if (argc < 6) { fprintf(stderr, "usage: query <store> <threads> <state> <d1> <d2>\n"); return 2; }
    int T = std::max(1, atoi(argv[2]));
    std::string st1 = argv[3], s2 = argv[4], s3 = argv[5];
    int64_t dlo, dhi;
    if (!parse_date(s2, dlo) || !parse_date(s3, dhi)) { fprintf(stderr, "bad date\n"); return 2; }

    Store st = Store::open(argv[1]);
    const Table &R = st.table("reading"), &P = st.table("pump"), &S = st.table("site");
    const Column &r_pump = R.col("r_pump"), &r_day = R.col("r_day"), &r_power = R.col("r_power"),
                 &r_flow = R.col("r_flow"), &r_state = R.col("r_state");
    const Column &p_id = P.col("p_id"), &p_site = P.col("p_site"), &s_id = S.col("s_id"), &s_region = S.col("s_region");
    if (r_state.enc != Enc::Char1) violated("r_state enc is char1");

    // ---- region groups (ordered) ----
    uint32_t ngroups = 0;
    std::vector<std::string> gname;
    std::vector<uint32_t> grp_of_site(S.rows);
    if (s_region.enc == Enc::Dict) {
        fprintf(stderr, "PATH s_region_dict=fast\n");
        ngroups = s_region.dict_size;
        for (uint32_t c = 0; c < ngroups; c++) gname.emplace_back(s_region.dict_entry(c));
        for (uint64_t i = 0; i < S.rows; i++) grp_of_site[i] = s_region.code(i);
    } else {
        fprintf(stderr, "PATH s_region_dict=general\n");
        std::map<std::string, uint32_t> m;
        for (uint64_t i = 0; i < S.rows; i++) m.emplace(std::string(s_region.str(i)), 0);
        for (auto& kv : m) { kv.second = ngroups++; gname.push_back(kv.first); }
        for (uint64_t i = 0; i < S.rows; i++) grp_of_site[i] = m[std::string(s_region.str(i))];
    }
    // site id -> site row
    std::vector<uint32_t> grp_of_pump(P.rows);
    {
        std::unordered_map<int64_t, uint64_t> srow;
        if (s_id.dense) fprintf(stderr, "PATH s_id_dense=fast\n");
        else {
            fprintf(stderr, "PATH s_id_dense=general\n");
            srow.reserve(S.rows * 2);
            for (uint64_t i = 0; i < S.rows; i++) srow[s_id.get(i)] = i;
        }
        for (uint64_t i = 0; i < P.rows; i++) {
            int64_t sv = p_site.get(i);
            uint64_t r;
            if (s_id.dense) r = (uint64_t)(sv - s_id.base);
            else { auto it = srow.find(sv); if (it == srow.end()) violated("p_site references existing site"); r = it->second; }
            if (r >= S.rows) violated("p_site references existing site");
            grp_of_pump[i] = grp_of_site[r];
        }
    }
    // r_pump value -> group: direct array over [rp_min, rp_max]
    int64_t rpmin = r_pump.min, rpmax = r_pump.max;
    std::vector<uint32_t> gp;  // index: r_pump value - rpmin
    std::unordered_map<int64_t, uint32_t> gph;
    bool direct = R.rows == 0 || (uint64_t)(rpmax - rpmin) < (1ull << 27);
    if (R.rows > 0) {
        if (p_id.dense) {
            fprintf(stderr, "PATH p_id_dense=fast\n");
            if (direct) {
                gp.assign(rpmax - rpmin + 1, 0);
                for (int64_t v = rpmin; v <= rpmax; v++) {
                    int64_t r = v - p_id.base;
                    if (r >= 0 && (uint64_t)r < P.rows) gp[v - rpmin] = grp_of_pump[r];
                }
            }
        } else {
            fprintf(stderr, "PATH p_id_dense=general\n");
            if (direct) gp.assign(rpmax - rpmin + 1, 0);
            for (uint64_t i = 0; i < P.rows; i++) {
                int64_t v = p_id.get(i);
                if (direct) { if (v >= rpmin && v <= rpmax) gp[v - rpmin] = grp_of_pump[i]; }
                else gph[v] = grp_of_pump[i];
            }
        }
        if (!direct && p_id.dense) for (uint64_t i = 0; i < P.rows; i++) gph[p_id.base + (int64_t)i] = grp_of_pump[i];
    }

    std::vector<Part> parts;
    unsigned char sc = st1.size() == 1 ? (unsigned char)st1[0] : 0;
    bool any = st1.size() == 1 && r_state.counts && r_state.counts[sc] > 0 && dlo < dhi && R.rows > 0
               && dhi > r_day.min && dlo <= r_day.max;
    const uint8_t* state = (const uint8_t*)r_state.data;
    auto month_of = [](int64_t d) { Ymd c = civil_from_days(d); return (int64_t)c.y * 12 + (c.m - 1); };

    if (any) {
        int64_t lo = std::max(dlo, r_day.min), hi = std::min(dhi - 1, r_day.max);  // inclusive day range
        if (r_day.sorted) {
            fprintf(stderr, "PATH r_day_sorted=fast\n");
            // month segments
            struct Item { uint64_t b, e; int64_t month; };
            std::vector<Item> items;
            int64_t m0 = month_of(lo), m1 = month_of(hi);
            const uint64_t CH = 65536;
            for (int64_t m = m0; m <= m1; m++) {
                int64_t y = (m >= 0 ? m / 12 : -((-m + 11) / 12));
                unsigned mo = (unsigned)(m - y * 12) + 1;
                int64_t ds = std::max(lo, days_from_civil(y, mo, 1));
                int64_t de = std::min(hi + 1, mo == 12 ? days_from_civil(y + 1, 1, 1) : days_from_civil(y, mo + 1, 1));
                uint64_t a = r_day.lower_bound_row(ds), b = r_day.lower_bound_row(de);
                for (uint64_t x = a; x < b; x += CH) items.push_back({x, std::min(b, x + CH), m});
            }
            int TT = (int)std::min<size_t>((size_t)T, items.size());
            std::vector<std::vector<Part>> tparts(std::max(1, TT));
            if (!items.empty())
            parallel_for(items.size(), TT, [&](size_t it, int tid) {
                thread_local std::vector<int64_t> cnt, es, fs;
                if (cnt.size() != ngroups) { cnt.assign(ngroups, 0); es.assign(ngroups, 0); fs.assign(ngroups, 0); }
                const Item& I = items[it];
                r_pump.visit([&](auto pp) { r_power.visit([&](auto pw) { r_flow.visit([&](auto fl) {
                    if (direct) {
                        const uint32_t* g = gp.data();
                        int64_t off = r_pump.base - rpmin;
                        for (uint64_t i = I.b; i < I.e; i++) {
                            if (state[i] != sc) continue;
                            uint32_t k = g[(int64_t)pp[i] + off];
                            cnt[k]++; es[k] += (int64_t)pw[i]; fs[k] += (int64_t)fl[i];
                        }
                    } else {
                        for (uint64_t i = I.b; i < I.e; i++) {
                            if (state[i] != sc) continue;
                            auto f = gph.find(r_pump.base + (int64_t)pp[i]);
                            if (f == gph.end()) violated("r_pump references existing pump");
                            uint32_t k = f->second;
                            cnt[k]++; es[k] += (int64_t)pw[i]; fs[k] += (int64_t)fl[i];
                        }
                    }
                }); }); });
                for (uint32_t k = 0; k < ngroups; k++) if (cnt[k]) {
                    tparts[tid].push_back({I.month, k, cnt[k], (__int128)es[k] + (__int128)r_power.base * cnt[k],
                                           (__int128)fs[k] + (__int128)r_flow.base * cnt[k]});
                    cnt[k] = es[k] = fs[k] = 0;
                }
            });
            for (auto& v : tparts) parts.insert(parts.end(), v.begin(), v.end());
        } else {
            fprintf(stderr, "PATH r_day_sorted=general\n");
            size_t nb = R.nblocks;
            int TT = (int)std::min<size_t>((size_t)T, std::max<size_t>(1, nb));
            std::vector<std::map<std::pair<int64_t, uint32_t>, Part>> tm(TT);
            parallel_for(nb, TT, [&](size_t b, int tid) {
                if (r_day.zmax(b) < lo || r_day.zmin(b) > hi) return;
                uint64_t B = R.block_begin(b), E = R.block_end(b);
                auto& M = tm[tid];
                r_day.visit([&](auto dd) { r_pump.visit([&](auto pp) {
                    for (uint64_t i = B; i < E; i++) {
                        if (state[i] != sc) continue;
                        int64_t d = r_day.base + (int64_t)dd[i];
                        if (d < lo || d > hi) continue;
                        int64_t pv = r_pump.base + (int64_t)pp[i];
                        uint32_t k;
                        if (direct) k = gp[pv - rpmin];
                        else { auto f = gph.find(pv); if (f == gph.end()) violated("r_pump references existing pump"); k = f->second; }
                        int64_t m = month_of(d);
                        Part& p = M[{m, k}];
                        p.month = m; p.g = k; p.cnt++; p.e += r_power.get(i); p.f += r_flow.get(i);
                    }
                }); });
            });
            for (auto& M : tm) for (auto& kv : M) parts.push_back(kv.second);
        }
    } else {
        fprintf(stderr, r_day.sorted ? "PATH r_day_sorted=fast\n" : "PATH r_day_sorted=general\n");
    }

    std::sort(parts.begin(), parts.end(), [](const Part& a, const Part& b) {
        return a.g != b.g ? a.g < b.g : a.month < b.month; });
    std::string out;
    char buf[256];
    for (size_t i = 0; i < parts.size();) {
        Part acc = parts[i];
        size_t j = i + 1;
        while (j < parts.size() && parts[j].g == acc.g && parts[j].month == acc.month) {
            acc.cnt += parts[j].cnt; acc.e += parts[j].e; acc.f += parts[j].f; j++;
        }
        i = j;
        out += gname[acc.g];
        int64_t m = acc.month;
        int64_t y = (m >= 0 ? m / 12 : -((-m + 11) / 12));
        int64_t mo = m - y * 12 + 1;
        char* o = buf;
        *o++ = '|'; o = format_int(y, o); *o++ = '|'; o = format_int(mo, o); *o++ = '|'; o = format_int(acc.cnt, o);
        *o++ = '|'; o = fmt128(acc.e, o); *o++ = '|';
        double avg = (double)((long double)acc.f / ((long double)acc.cnt * 100.0L));
        o += snprintf(o, 40, "%.17g", avg);
        *o++ = '\n';
        out.append(buf, o - buf);
    }
    fwrite(out.data(), 1, out.size(), stdout);
    return 0;
}
