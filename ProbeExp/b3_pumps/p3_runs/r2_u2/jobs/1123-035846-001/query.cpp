// U2: top 20 pumps (model prefix, installed before a day, with an expensive service of a kind)
//     by number of readings above a pressure threshold.
// Usage: ./query <store_dir> <num_threads> <prefix> <date> <pressure> <kind> <cost>
#include "/path/to/AgentDB/ProbeExp/b3_pumps/published/store.h"

#include <cstdio>
#include <string>
#include <unordered_map>
#include <vector>

using namespace agentdb;

// ---------------------------------------------------------------- parameter parsing
// DECIMAL(p,2) cast: optional sign, digits, optional '.' digits; rounds half away from zero to 2 places.
static bool parse_decimal(const char* s, int64_t& out) {
    while (*s == ' ' || *s == '\t') s++;
    bool neg = false;
    if (*s == '+' || *s == '-') neg = (*s++ == '-');
    if (!*s) return false;
    __int128 ip = 0; int nd = 0;
    while (*s >= '0' && *s <= '9') { ip = ip * 10 + (*s++ - '0'); nd++; if (ip > (__int128)1e30) return false; }
    int64_t frac = 0; int fd = 0; bool round_up = false;
    if (*s == '.') {
        s++;
        while (*s >= '0' && *s <= '9') {
            if (fd < 2) frac = frac * 10 + (*s - '0');
            else if (fd == 2) round_up = (*s >= '5');
            fd++; s++;
        }
    }
    if (nd == 0 && fd == 0) return false;
    while (*s == ' ' || *s == '\t') s++;
    if (*s) return false;
    if (fd == 1) frac *= 10;
    __int128 v = ip * 100 + frac + (round_up ? 1 : 0);
    if (v > (__int128)INT64_MAX / 2) return false;
    out = neg ? -(int64_t)v : (int64_t)v;
    return true;
}
static bool parse_date(const char* s, int64_t& out) {
    // YYYY-MM-DD (also accepts 1-2 digit month/day)
    int y = 0, m = 0, d = 0, n = 0;
    const char* p = s;
    while (*p == ' ') p++;
    bool neg = false;
    if (*p == '-') { neg = true; p++; }
    while (*p >= '0' && *p <= '9') { y = y * 10 + (*p++ - '0'); n++; }
    if (n == 0 || *p++ != '-') return false;
    n = 0; while (*p >= '0' && *p <= '9') { m = m * 10 + (*p++ - '0'); n++; }
    if (n == 0 || *p++ != '-') return false;
    n = 0; while (*p >= '0' && *p <= '9') { d = d * 10 + (*p++ - '0'); n++; }
    if (n == 0) return false;
    while (*p == ' ') p++;
    if (*p) return false;
    if (neg) y = -y;
    if (m < 1 || m > 12 || d < 1 || d > 31) return false;
    out = days_from_civil(y, (unsigned)m, (unsigned)d);
    return true;
}

[[noreturn]] static void die(const std::string& msg, int code = 2) {
    fprintf(stderr, "%s\n", msg.c_str());
    exit(code);
}

// ---------------------------------------------------------------- reading scan kernel
// For rows [b,e): if pressure >= pth (stored domain) look up the group of the pump; count it.
template <class GT, class PA, class RA>
static inline void scan_rows(PA pump, RA pres, uint64_t pth, const GT* gm, uint32_t* cnt, uint64_t b, uint64_t e) {
    constexpr GT NONE = (GT)~(GT)0;
    for (uint64_t i = b; i < e; i++) {
        if ((uint64_t)pres[i] >= pth) {
            GT g = gm[(uint64_t)pump[i]];
            if (g != NONE) cnt[g]++;
        }
    }
}

int main(int argc, char** argv) {
    if (argc != 8) die("usage: query <store_dir> <num_threads> <model_prefix> <installed_before> <pressure> <kind> <cost>");
    const std::string dir = argv[1];
    int T = atoi(argv[2]);
    if (T < 1) T = 1;
    const std::string_view prefix(argv[3]);
    int64_t inst_before, pres_th, cost_th;
    if (!parse_date(argv[4], inst_before)) die("bad date parameter $2");
    if (!parse_decimal(argv[5], pres_th)) die("bad decimal parameter $3");
    const std::string_view kind(argv[6]);
    if (!parse_decimal(argv[7], cost_th)) die("bad decimal parameter $5");

    Store st = Store::open(dir);
    const Table &P = st.table("pump"), &R = st.table("reading"), &V = st.table("service");
    const Column &p_id = P.col("p_id"), &p_model = P.col("p_model"), &p_inst = P.col("p_installed");
    const Column &r_pump = R.col("r_pump"), &r_pres = R.col("r_pressure");
    const Column &v_pump = V.col("v_pump"), &v_kind = V.col("v_kind"), &v_cost = V.col("v_cost");

    // ---- facts -> paths (printed once per run)
    bool model_dict = p_model.enc == Enc::Dict;
    bool kind_dict = v_kind.enc == Enc::Dict;
    // Direct key-indexed arrays over [lo, p_id.max]: lo covers p_id.min and the stored-domain origin of r_pump/v_pump.
    // FKs reference existing pumps (contract), so every r_pump/v_pump value lies in [p_id.min, p_id.max].
    int64_t lo = std::min({p_id.min, r_pump.base, v_pump.base});
    const uint64_t key_span = (P.rows == 0) ? 0 : (uint64_t)(p_id.max - lo) + 1;
    bool direct = P.rows > 0 && lo >= 0 && key_span <= std::max<uint64_t>(8 * P.rows, 1u << 20) &&
                        key_span <= (1ull << 31);
#ifdef FORCE_GENERAL  // test build only: exercise the general paths on a store where the facts hold
    model_dict = false; kind_dict = false; direct = false;
#endif
    fprintf(stderr, "PATH p_model_dict=%s\n", model_dict ? "fast" : "general");
    fprintf(stderr, "PATH v_kind_dict=%s\n", kind_dict ? "fast" : "general");
    fprintf(stderr, "PATH pump_key_direct_index=%s\n", direct ? "fast" : "general");

    std::string out;
    auto finish = [&]() {
        fwrite(out.data(), 1, out.size(), stdout);
        fflush(stdout);
        exit(0);
    };
    if (P.rows == 0 || R.rows == 0 || V.rows == 0) finish();
    if (R.rows >= (1ull << 32) || P.rows >= (1ull << 32)) {  // 32-bit per-thread counters / pump rows
        fprintf(stderr, "ASSUMPTION VIOLATED: reading/pump row count below 2^32\n");
        return 3;
    }

    // ---- trivially empty predicates (exact min/max facts)
    if (pres_th >= r_pres.max) finish();     // no reading has pressure > threshold
    if (cost_th >= v_cost.max) finish();     // no service costs more than the threshold
    if (inst_before <= p_inst.min) finish(); // no pump installed before the day

    // ---- service kind code
    int64_t kcode = -1;
    if (kind_dict) {
        kcode = v_kind.find_code(kind);
        if (kcode < 0) finish();
    }
    // stored-domain thresholds, ">= x" form, clamped to the column range
    const uint64_t cost_ge = (uint64_t)(std::max(cost_th + 1, v_cost.min) - v_cost.base);
    const uint64_t pres_ge = (uint64_t)(std::max(pres_th + 1, r_pres.min) - r_pres.base);

    // ---- model prefix evaluated once per dictionary entry
    std::vector<uint8_t> model_ok;
    if (model_dict) {
        model_ok.resize(p_model.dict_size);
        for (uint32_t c = 0; c < p_model.dict_size; c++) {
            std::string_view s = p_model.dict_entry(c);
            model_ok[c] = s.size() >= prefix.size() && memcmp(s.data(), prefix.data(), prefix.size()) == 0;
        }
    }
    auto pump_passes = [&](uint64_t i) -> bool {
        if (p_inst.get(i) >= inst_before) return false;
        if (model_dict) return model_ok[p_model.code(i)];
        std::string_view s = p_model.str(i);
        return s.size() >= prefix.size() && memcmp(s.data(), prefix.data(), prefix.size()) == 0;
    };

    // ---- service semi-join: set of pump keys with an expensive service of the kind
    // marks: direct -> byte array over key span; general -> per-thread key vectors merged into a hash set
    const int TV = (int)std::max<uint64_t>(1, std::min<uint64_t>((uint64_t)T, (V.rows + 32767) / 32768));
    std::unique_ptr<std::atomic<uint8_t>[]> mark;
    std::vector<std::vector<int64_t>> vkeys;
    if (direct) {
        mark.reset(new std::atomic<uint8_t>[key_span]);
        memset((void*)mark.get(), 0, key_span);
    } else {
        vkeys.resize(TV);
    }
    {
        const uint64_t CH = 32768, nch = (V.rows + CH - 1) / CH;
        parallel_for(nch, TV, [&](size_t c, int tid) {
            uint64_t b = c * CH, e = std::min(V.rows, b + CH);
            v_pump.visit([&](auto vp) {
                v_cost.visit([&](auto vc) {
                    auto emit = [&](uint64_t i) {
                        int64_t key = v_pump.base + (int64_t)vp[i];
                        if (direct) mark[(uint64_t)(key - lo)].store(1, std::memory_order_relaxed);
                        else vkeys[tid].push_back(key);
                    };
                    if (kind_dict) {
                        v_kind.visit_codes([&](auto kc) {
                            for (uint64_t i = b; i < e; i++)
                                if ((int64_t)kc[i] == kcode && (uint64_t)vc[i] >= cost_ge) emit(i);
                        });
                    } else {
                        for (uint64_t i = b; i < e; i++)
                            if ((uint64_t)vc[i] >= cost_ge && v_kind.str(i) == kind) emit(i);
                    }
                });
            });
        });
    }
    std::unordered_map<int64_t, uint32_t> gmap_h;  // general path: key -> group
    if (!direct) {
        size_t tot = 0;
        for (auto& v : vkeys) tot += v.size();
        gmap_h.reserve(tot * 2 + 16);
        for (auto& v : vkeys)
            for (int64_t k : v) gmap_h.emplace(k, UINT32_MAX);  // UINT32_MAX = serviced, not (yet) a group
        vkeys.clear();
    }

    // ---- groups: pumps passing all pump-side predicates; group id -> pump row
    std::vector<uint32_t> grow;  // pump row of each group
    int64_t gkmin = INT64_MAX, gkmax = INT64_MIN;
    std::vector<uint32_t> gmap32;
    std::vector<uint16_t> gmap16;
    {
        std::vector<std::pair<uint64_t, int64_t>> sel;  // (row, key)
        p_id.visit([&](auto pk) {
            for (uint64_t i = 0; i < P.rows; i++) {
                int64_t key = p_id.base + (int64_t)pk[i];
                bool serviced;
                if (direct) serviced = mark[(uint64_t)(key - lo)].load(std::memory_order_relaxed);
                else serviced = gmap_h.count(key) != 0;
                if (!serviced || !pump_passes(i)) continue;
                sel.emplace_back(i, key);
            }
        });
        if (sel.empty()) finish();
        grow.reserve(sel.size());
        const bool small = sel.size() < 0xFFFF;
        if (direct) {
            if (small) gmap16.assign(key_span, 0xFFFF); else gmap32.assign(key_span, 0xFFFFFFFFu);
        }
        for (size_t g = 0; g < sel.size(); g++) {
            grow.push_back((uint32_t)sel[g].first);
            int64_t key = sel[g].second;
            gkmin = std::min(gkmin, key); gkmax = std::max(gkmax, key);
            if (direct) { if (small) gmap16[(uint64_t)(key - lo)] = (uint16_t)g; else gmap32[(uint64_t)(key - lo)] = (uint32_t)g; }
            else gmap_h[key] = (uint32_t)g;
        }
        mark.reset();
    }
    const uint32_t G = (uint32_t)grow.size();

    // ---- reading scan
    const uint64_t CH = 16384, nch = (R.rows + CH - 1) / CH;
    const int TR = (int)std::max<uint64_t>(1, std::min<uint64_t>((uint64_t)T, nch));
    std::vector<std::vector<uint32_t>> cnt(TR);
    const int64_t pres_ge_val = (int64_t)pres_ge + r_pres.base;  // logical threshold (>=)
    const uint64_t roff = (uint64_t)(r_pump.base - lo);            // stored r_pump -> key index
    parallel_for(nch, TR, [&](size_t c, int tid) {
        uint64_t b = c * CH, e = std::min(R.rows, b + CH);
        uint64_t blk = b / R.block_rows;
        // zone maps: skip when no row can pass the pressure or pump-key range
        if (r_pres.zmax(blk) < pres_ge_val) return;
        if (r_pump.zmax(blk) < gkmin || r_pump.zmin(blk) > gkmax) return;
        auto& C = cnt[tid];
        if (C.empty()) C.assign(G, 0);
        uint32_t* cp = C.data();
        r_pump.visit([&](auto pa) {
            r_pres.visit([&](auto ra) {
                if (direct) {
                    if (!gmap16.empty()) scan_rows<uint16_t>(pa, ra, pres_ge, gmap16.data() + roff, cp, b, e);
                    else scan_rows<uint32_t>(pa, ra, pres_ge, gmap32.data() + roff, cp, b, e);
                } else {
                    for (uint64_t i = b; i < e; i++) {
                        if ((uint64_t)ra[i] < pres_ge) continue;
                        auto it = gmap_h.find(r_pump.base + (int64_t)pa[i]);
                        if (it != gmap_h.end() && it->second != UINT32_MAX) cp[it->second]++;
                    }
                }
            });
        });
    });

    // ---- merge + top 20 (count desc, p_id asc)
    std::vector<uint64_t> total(G, 0);
    for (auto& C : cnt)
        if (!C.empty())
            for (uint32_t g = 0; g < G; g++) total[g] += C[g];
    struct Row { uint64_t cnt; int64_t key; uint32_t row; };
    std::vector<Row> rows;
    for (uint32_t g = 0; g < G; g++)
        if (total[g]) rows.push_back({total[g], p_id.get(grow[g]), grow[g]});
    auto cmp = [](const Row& a, const Row& b) { return a.cnt != b.cnt ? a.cnt > b.cnt : a.key < b.key; };
    size_t k = std::min<size_t>(20, rows.size());
    std::partial_sort(rows.begin(), rows.begin() + k, rows.end(), cmp);
    char buf[64];
    for (size_t i = 0; i < k; i++) {
        char* q = format_int(rows[i].key, buf);
        out.append(buf, q - buf);
        out.push_back('|');
        std::string_view m = p_model.str(rows[i].row);
        out.append(m.data(), m.size());
        out.push_back('|');
        q = format_int((int64_t)rows[i].cnt, buf);
        out.append(buf, q - buf);
        out.push_back('\n');
    }
    finish();
}
