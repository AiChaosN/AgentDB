// U3: sites on two soil types: service spend since a day ($1) against anomalies (r_state='R' AND r_power=0).
// Plan: site -> group id (soil IN ($2,$3)), pump key -> group id table, then one parallel pass over
// service (v_day >= $1: count, sum cost per group) and reading (power==0 && state=='R': count per group).
#include "store.h"

#include <cctype>
#include <cinttypes>

using namespace agentdb;

static void path(const char* name, bool fast) { fprintf(stderr, "PATH %s=%s\n", name, fast ? "fast" : "general"); }
[[noreturn]] static void violated(const char* what) {
    fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    exit(3);
}

static bool parse_date(const char* s, int64_t& out) {
    const char* p = s;
    while (*p == ' ') p++;
    int64_t y = 0; unsigned m = 0, d = 0; int n;
    for (n = 0; isdigit((unsigned char)*p); n++) y = y * 10 + (*p++ - '0');
    if (!n || *p++ != '-') return false;
    for (n = 0; isdigit((unsigned char)*p); n++) m = m * 10 + (*p++ - '0');
    if (!n || *p++ != '-') return false;
    for (n = 0; isdigit((unsigned char)*p); n++) d = d * 10 + (*p++ - '0');
    if (!n) return false;
    while (*p == ' ') p++;
    if (*p || m < 1 || m > 12 || d < 1 || d > 31) return false;
    out = days_from_civil(y, m, d);
    return true;
}

static char* format_i128_decimal(__int128 cents, char* o) {
    unsigned __int128 u = cents < 0 ? (unsigned __int128)0 - (unsigned __int128)cents : (unsigned __int128)cents;
    if (cents < 0) *o++ = '-';
    unsigned __int128 ip = u / 100;
    unsigned f = (unsigned)(u % 100);
    char tmp[48]; int n = 0;
    do { tmp[n++] = char('0' + (unsigned)(ip % 10)); ip /= 10; } while (ip);
    while (n) *o++ = tmp[--n];
    o[0] = '.'; o[1] = char('0' + f / 10); o[2] = char('0' + f % 10);
    return o + 3;
}

// Maps a key value (int64) to a group id (int32, -1 = none). Direct array over [lo, hi] if the range is small.
struct KeyMap {
    bool direct = true;
    int64_t lo = 0, hi = -1;
    std::vector<int32_t> tab;
    std::unordered_map<int64_t, int32_t> hash;
    void init(int64_t lo_, int64_t hi_, uint64_t nkeys) {
        lo = lo_; hi = hi_;
        unsigned __int128 range = (unsigned __int128)(__int128)(hi - lo) + 1;
        uint64_t lim = std::max<uint64_t>(16 * nkeys, 1u << 20);
        direct = hi >= lo && range <= lim && range <= (1ull << 28);
        if (direct) tab.assign((size_t)range, -1);
        else hash.reserve(nkeys * 2);
    }
    void set(int64_t k, int32_t g) {
        if (direct) { if (k >= lo && k <= hi) tab[(size_t)(k - lo)] = g; }
        else hash[k] = g;
    }
    int32_t get(int64_t k) const {
        if (direct) return (k >= lo && k <= hi) ? tab[(size_t)(k - lo)] : -1;
        auto it = hash.find(k);
        return it == hash.end() ? -1 : it->second;
    }
};

struct Acc {
    std::vector<uint64_t> an, sc;
    std::vector<__int128> ss;
    bool init = false;
};

int main(int argc, char** argv) {
    if (argc < 6) {
        fprintf(stderr, "usage: %s <store_dir> <num_threads> <since_date> <soil1> <soil2>\n", argv[0]);
        return 2;
    }
    int T = atoi(argv[2]);
    if (T < 1) T = 1;
    int64_t since;
    if (!parse_date(argv[3], since)) { fprintf(stderr, "bad date: %s\n", argv[3]); return 2; }
    std::string soilA = argv[4], soilB = argv[5];

    Store st = Store::open(argv[1]);
    const Table &S = st.table("site"), &P = st.table("pump"), &R = st.table("reading"), &V = st.table("service");
    const Column &s_id = S.col("s_id"), &s_name = S.col("s_name"), &s_soil = S.col("s_soil");
    const Column &p_id = P.col("p_id"), &p_site = P.col("p_site");
    const Column &r_pump = R.col("r_pump"), &r_power = R.col("r_power"), &r_state = R.col("r_state");
    const Column &v_pump = V.col("v_pump"), &v_day = V.col("v_day"), &v_cost = V.col("v_cost");

    // ---------------- sites: soil filter -> groups ----------------
    std::vector<uint32_t> grp_site;               // group -> site row
    std::vector<int32_t> site_grp(S.rows, -1);    // site row -> group
    {
        bool okA = soilA.size() == 1, okB = soilB.size() == 1;
        for (uint64_t j = 0; j < S.rows; j++) {
            std::string_view sv = s_soil.str(j);
            if ((okA && sv == soilA) || (okB && sv == soilB)) {
                site_grp[j] = (int32_t)grp_site.size();
                grp_site.push_back((uint32_t)j);
            }
        }
    }
    const uint32_t G = (uint32_t)grp_site.size();

    // Cheap empty-result checks (all exact): no qualifying site, no service on/after $1, no reading with power 0.
    bool empty = G == 0 || P.rows == 0 || V.rows == 0 || R.rows == 0 || since > v_day.max || 0 < r_power.min ||
                 0 > r_power.max;

    // ---------------- site key -> group (lookups of p_site values) ----------------
    KeyMap smap;
    if (!empty) {
        smap.init(std::min(s_id.min, p_site.min), std::max(s_id.max, p_site.max), S.rows);
        path("site_key_direct", smap.direct);
        s_id.visit([&](auto p) {
            for (uint64_t j = 0; j < S.rows; j++) smap.set(s_id.base + (int64_t)p[j], site_grp[j]);
        });
    }
    // ---------------- pump key -> group (lookups of r_pump / v_pump values) ----------------
    KeyMap pmap;
    if (!empty) {
        int64_t lo = std::min({p_id.min, r_pump.min, v_pump.min});
        int64_t hi = std::max({p_id.max, r_pump.max, v_pump.max});
        pmap.init(lo, hi, P.rows);
        path("pump_key_direct", pmap.direct);
        p_id.visit([&](auto pi) {
            p_site.visit([&](auto ps) {
                for (uint64_t i = 0; i < P.rows; i++)
                    pmap.set(p_id.base + (int64_t)pi[i], smap.get(p_site.base + (int64_t)ps[i]));
            });
        });
    }

    std::vector<Acc> acc(T);
    if (!empty) {
        // r_state: need a byte array where 'R' rows have byte == sc.
        const bool state_bytes = r_state.enc == Enc::Char1 || (r_state.enc == Enc::Dict && r_state.width == 1);
        path("r_state_bytecodes", state_bytes);
        int64_t rcode = -1;
        if (r_state.enc == Enc::Char1) rcode = 'R';
        else if (r_state.enc == Enc::Dict) rcode = r_state.find_code("R");
        if (r_state.enc == Enc::Char1 && r_state.counts && r_state.counts[(unsigned char)'R'] == 0) rcode = -1;
        const bool no_R = (r_state.enc == Enc::Char1 || r_state.enc == Enc::Dict) && rcode < 0;

        // Work items: service chunks first, then reading chunks.
        const uint64_t CH = 16384;
        const uint64_t nV = (V.rows + CH - 1) / CH, nR = no_R ? 0 : (R.rows + CH - 1) / CH;
        const uint64_t pz = (uint64_t)(0 - r_power.base);           // stored value of power 0
        const uint64_t dz = since <= v_day.min ? 0 : (uint64_t)(since - v_day.base);  // stored threshold

        auto work = [&](size_t item, int tid) {
            Acc& a = acc[tid];
            if (!a.init) { a.an.assign(G, 0); a.sc.assign(G, 0); a.ss.assign(G, 0); a.init = true; }
            if (item < nV) {
                uint64_t b = item * CH, e = std::min(V.rows, b + CH);
                uint64_t blk = b / V.block_rows;
                if (v_day.zmax(blk) < since) return;
                uint64_t* sc = a.sc.data(); __int128* ss = a.ss.data();
                v_day.visit([&](auto vd) { v_pump.visit([&](auto vp) { v_cost.visit([&](auto vc) {
                    const int64_t cb = v_cost.base, pb = v_pump.base;
                    for (uint64_t i = b; i < e; i++) {
                        if ((uint64_t)vd[i] >= dz) {
                            int32_t g = pmap.get(pb + (int64_t)vp[i]);
                            if (g >= 0) { sc[g]++; ss[g] += cb + (int64_t)vc[i]; }
                        }
                    }
                }); }); });
                return;
            }
            uint64_t b = (item - nV) * CH, e = std::min(R.rows, b + CH);
            uint64_t blk = b / R.block_rows;
            if (r_power.zmin(blk) > 0 || r_power.zmax(blk) < 0) return;
            uint64_t* an = a.an.data();
            std::vector<uint8_t> tmp;
            const uint8_t* stp;
            uint8_t sbyte;
            if (state_bytes) { stp = (const uint8_t*)r_state.data; sbyte = (uint8_t)rcode; }
            else {   // general: materialise an "is R" byte per row of this chunk
                tmp.resize(e - b);
                for (uint64_t i = b; i < e; i++) tmp[i - b] = r_state.str(i) == "R";
                stp = tmp.data() - b; sbyte = 1;
            }
            r_power.visit([&](auto pw) { r_pump.visit([&](auto pp) {
                const int64_t pb = r_pump.base;
                if (pmap.direct) {
                    const int32_t* tab = pmap.tab.data();
                    const int64_t off = pb - pmap.lo;   // all r_pump values lie in [lo,hi] by construction
                    for (uint64_t i = b; i < e; i++) {
                        if ((uint64_t)pw[i] == pz && stp[i] == sbyte) {
                            int32_t g = tab[(int64_t)pp[i] + off];
                            if (g >= 0) an[g]++;
                        }
                    }
                } else {
                    for (uint64_t i = b; i < e; i++) {
                        if ((uint64_t)pw[i] == pz && stp[i] == sbyte) {
                            int32_t g = pmap.get(pb + (int64_t)pp[i]);
                            if (g >= 0) an[g]++;
                        }
                    }
                }
            }); });
        };
        parallel_for(nV + nR, T, work);
    }

    // ---------------- merge, rank, print ----------------
    struct Row { uint64_t an, sc; __int128 cost; int64_t sid; uint32_t srow; };
    std::vector<Row> rows;
    if (!empty) {
        for (uint32_t g = 0; g < G; g++) {
            uint64_t an = 0, sc = 0; __int128 ss = 0;
            for (auto& a : acc) if (a.init) { an += a.an[g]; sc += a.sc[g]; ss += a.ss[g]; }
            if (an && sc) rows.push_back({an, sc, ss, s_id.get(grp_site[g]), grp_site[g]});
        }
    }
    auto cmp = [](const Row& x, const Row& y) {
        if (x.an != y.an) return x.an > y.an;
        if (x.cost != y.cost) return x.cost > y.cost;
        return x.sid < y.sid;
    };
    size_t k = std::min<size_t>(25, rows.size());
    std::partial_sort(rows.begin(), rows.begin() + k, rows.end(), cmp);
    std::string out;
    char buf[96];
    for (size_t i = 0; i < k; i++) {
        const Row& r = rows[i];
        char* o = format_int(r.sid, buf); *o++ = '|'; out.append(buf, o - buf);
        out.append(s_name.str(r.srow)); out.push_back('|');
        o = format_int((int64_t)r.sc, buf); *o++ = '|';
        o = format_i128_decimal(r.cost, o); *o++ = '|';
        o = format_int((int64_t)r.an, o); *o++ = '\n';
        out.append(buf, o - buf);
    }
    fwrite(out.data(), 1, out.size(), stdout);
    return 0;
}
