// U2: top 20 pumps (model prefix, installed before a day, with an expensive service of one kind)
// by number of readings above a pressure threshold.
//
// Plan
//   1. pump (serial, small): model prefix (once per dictionary entry) + installed-before  -> candidate pumps,
//      each gets a compact slot 1..Q (0 = not a candidate). key -> slot via a direct array over the r_pump
//      key range (or a hash table when that range is huge).
//   2. one parallel pass over work items:
//        service chunks: v_kind = $4 AND v_cost > $5  -> served[slot(v_pump)] = 1
//        reading blocks (zone-map pruned on r_pressure): r_pressure > $3 -> cnt_thread[slot(r_pump)]++
//   3. merge per-thread counts only for served slots, top-20 by (count desc, p_id asc).
#include "/path/to/AgentDB/ProbeExp/b3_pumps/published/store.h"

#include <cctype>
#include <cinttypes>

using namespace agentdb;

[[noreturn]] static void die(const std::string& m) {
    fprintf(stderr, "error: %s\n", m.c_str());
    exit(2);
}

// DECIMAL literal -> cents (round half away from zero beyond 2 fractional digits, like a DuckDB cast).
static bool parse_decimal(const char* s, int64_t& out) {
    while (*s == ' ' || *s == '\t') s++;
    bool neg = false;
    if (*s == '+' || *s == '-') { neg = *s == '-'; s++; }
    __int128 ip = 0;
    int nd = 0;
    while (isdigit((unsigned char)*s)) {
        if (ip < (__int128)1000000000000000000LL) ip = ip * 10 + (*s - '0');
        else return false;
        s++; nd++;
    }
    int64_t frac = 0;
    int nf = 0;
    bool up = false;
    if (*s == '.') {
        s++;
        while (isdigit((unsigned char)*s)) {
            if (nf < 2) frac = frac * 10 + (*s - '0');
            else if (nf == 2) up = *s >= '5';
            nf++; nd++; s++;
        }
    }
    while (*s == ' ' || *s == '\t') s++;
    if (*s || nd == 0) return false;
    for (int k = nf; k < 2; k++) frac *= 10;
    __int128 v = ip * 100 + frac + (up ? 1 : 0);
    if (v > (__int128)4000000000000000000LL) return false;
    out = neg ? -(int64_t)v : (int64_t)v;
    return true;
}

// DATE literal YYYY-MM-DD -> days since epoch
static bool parse_date(const char* s, int64_t& out) {
    while (*s == ' ') s++;
    int64_t y = 0, m = 0, d = 0;
    int ny = 0, nm = 0, ndd = 0;
    while (isdigit((unsigned char)*s)) { y = y * 10 + (*s++ - '0'); if (++ny > 6) return false; }
    if (*s++ != '-') return false;
    while (isdigit((unsigned char)*s)) { m = m * 10 + (*s++ - '0'); if (++nm > 2) return false; }
    if (*s++ != '-') return false;
    while (isdigit((unsigned char)*s)) { d = d * 10 + (*s++ - '0'); if (++ndd > 2) return false; }
    while (*s == ' ') s++;
    if (*s || !ny || !nm || !ndd || m < 1 || m > 12 || d < 1) return false;
    static const int mdays[] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    bool leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    int lim = mdays[m - 1] + (m == 2 && leap ? 1 : 0);
    if (d > lim) return false;
    out = days_from_civil(y, (unsigned)m, (unsigned)d);
    return true;
}

// Open-addressing hash key -> slot (general path when the key range is too large for a direct array).
struct KeyHash {
    std::vector<int64_t> keys;
    std::vector<uint32_t> vals;  // 0 = empty
    uint64_t mask = 0;
    int shift = 64;
    void init(size_t n) {
        size_t cap = 16;
        while (cap < 2 * n + 16) cap <<= 1;
        keys.assign(cap, 0); vals.assign(cap, 0); mask = cap - 1;
        shift = 64 - __builtin_ctzll(cap);
    }
    inline uint64_t h(int64_t k) const { return ((uint64_t)k * 0x9E3779B97F4A7C15ull) >> shift; }
    void put(int64_t k, uint32_t v) {
        uint64_t i = h(k);
        while (vals[i] && keys[i] != k) i = (i + 1) & mask;
        keys[i] = k; vals[i] = v;
    }
    inline uint32_t get(int64_t k) const {
        uint64_t i = h(k);
        while (vals[i]) { if (keys[i] == k) return vals[i]; i = (i + 1) & mask; }
        return 0;
    }
};

struct Top {
    uint64_t cnt;
    int64_t key;
    uint32_t slot;
};
static inline bool better(const Top& a, const Top& b) {  // a ranks before b
    return a.cnt != b.cnt ? a.cnt > b.cnt : a.key < b.key;
}
static void push_top(std::vector<Top>& t, const Top& x, size_t K) {
    if (t.size() == K && !better(x, t.back())) return;
    auto it = std::upper_bound(t.begin(), t.end(), x, [](const Top& a, const Top& b) { return better(a, b); });
    t.insert(it, x);
    if (t.size() > K) t.pop_back();
}

int main(int argc, char** argv) {
    if (argc != 8) die("usage: query <store_dir> <num_threads> <model_prefix> <installed_before> <pressure> <kind> <cost>");
    const std::string dir = argv[1];
    int T = atoi(argv[2]);
    if (T < 1) T = 1;
    const std::string prefix = argv[3];
    int64_t inst_before, pthr, cthr;
    if (!parse_date(argv[4], inst_before)) die("bad date $2");
    if (!parse_decimal(argv[5], pthr)) die("bad decimal $3");
    if (!parse_decimal(argv[7], cthr)) die("bad decimal $5");
    const std::string kind = argv[6];
    const size_t K = 20;

    Store st = Store::open(dir);
    const Table &P = st.table("pump"), &R = st.table("reading"), &V = st.table("service");
    const Column &p_id = P.col("p_id"), &p_model = P.col("p_model"), &p_inst = P.col("p_installed");
    const Column &r_pump = R.col("r_pump"), &r_pr = R.col("r_pressure");
    const Column &v_pump = V.col("v_pump"), &v_kind = V.col("v_kind"), &v_cost = V.col("v_cost");

    std::string out;
    auto finish = [&]() {
        fwrite(out.data(), 1, out.size(), stdout);
        fflush(stdout);
        _exit(0);
    };

    // ---------------- facts / paths ----------------
    const bool model_dict = p_model.enc == Enc::Dict;
    const bool kind_dict = v_kind.enc == Enc::Dict;
    // key domain = keys that occur in r_pump (a pump outside it has no reading -> no group)
    const int64_t dmin = r_pump.min, dmax = r_pump.max;
    const uint64_t range = R.rows ? (uint64_t)(dmax - dmin) + 1 : 0;
    const bool direct = R.rows && (uint64_t)(dmax - dmin) < (1ull << 26);
    fprintf(stderr, "PATH p_model_dict=%s\n", model_dict ? "fast" : "general");
    fprintf(stderr, "PATH v_kind_dict=%s\n", kind_dict ? "fast" : "general");
    fprintf(stderr, "PATH r_pump_key_range_direct=%s\n", direct ? "fast" : "general");

    // ---------------- trivially empty cases ----------------
    if (R.rows == 0 || P.rows == 0 || V.rows == 0) finish();
    if (pthr >= r_pr.max) finish();                // r_pressure > pthr impossible
    if (cthr >= v_cost.max) finish();              // v_cost > cthr impossible
    if (inst_before <= p_inst.min) finish();       // p_installed < d impossible
    int64_t kind_code = -1;
    if (kind_dict) {
        kind_code = v_kind.find_code(kind);
        if (kind_code < 0) finish();
    }

    // ---------------- 1. candidate pumps -> slots ----------------
    std::vector<uint8_t> model_ok;
    if (model_dict) {
        model_ok.resize(p_model.dict_size);
        for (uint32_t c = 0; c < p_model.dict_size; c++) {
            std::string_view e = p_model.dict_entry(c);
            model_ok[c] = e.size() >= prefix.size() && memcmp(e.data(), prefix.data(), prefix.size()) == 0;
        }
    }
    // p_installed < inst_before  <=>  stored < inst_lim (stored domain)
    const bool inst_all = inst_before > p_inst.max;
    const uint64_t inst_lim = (uint64_t)(inst_before - p_inst.base);  // > 0 since inst_before > min >= base

    std::vector<uint32_t> slot_of_row;  // pump row -> slot (only used to build maps)
    std::vector<uint32_t> slot_row;     // slot -> pump row
    std::vector<int64_t> slot_key;      // slot -> p_id
    slot_row.push_back(0); slot_key.push_back(0);
    {
        auto add = [&](uint64_t i) {
            int64_t k = p_id.get(i);
            if (k < dmin || k > dmax) return;  // no reading can reference it
            slot_row.push_back((uint32_t)i);
            slot_key.push_back(k);
        };
        p_inst.visit([&](auto ins) {
            if (model_dict) {
                p_model.visit_codes([&](auto mc) {
                    for (uint64_t i = 0; i < P.rows; i++)
                        if (model_ok[mc[i]] && (inst_all || (uint64_t)ins[i] < inst_lim)) add(i);
                });
            } else {
                for (uint64_t i = 0; i < P.rows; i++) {
                    if (!(inst_all || (uint64_t)ins[i] < inst_lim)) continue;
                    std::string_view e = p_model.str(i);
                    if (e.size() >= prefix.size() && memcmp(e.data(), prefix.data(), prefix.size()) == 0) add(i);
                }
            }
        });
    }
    const uint32_t Q = (uint32_t)slot_row.size() - 1;
    if (Q == 0) finish();

    // key -> slot
    uint32_t* slot_direct = nullptr;
    KeyHash kh;
    if (direct) {
        slot_direct = (uint32_t*)calloc(range, sizeof(uint32_t));
        for (uint32_t s = 1; s <= Q; s++) slot_direct[slot_key[s] - dmin] = s;
    } else {
        kh.init(Q);
        for (uint32_t s = 1; s <= Q; s++) kh.put(slot_key[s], s);
    }

    // ---------------- 2. parallel pass: service marks + reading counts ----------------
    std::vector<uint8_t> served(Q + 1, 0);
    uint8_t* served_p = served.data();

    // service predicate pieces (stored domain)
    const uint64_t cost_lo = cthr < v_cost.min ? 0 : (uint64_t)(cthr + 1 - v_cost.base);  // stored >= cost_lo
    // reading predicate: stored >= pr_lo
    const uint64_t pr_lo = pthr < r_pr.min ? 0 : (uint64_t)(pthr + 1 - r_pr.base);
    const int64_t r_off = dmin - r_pump.base;  // index = stored - r_off

    struct Item { uint64_t b, e; bool svc; };
    std::vector<Item> items;
    const uint64_t SV_CHUNK = 65536;
    for (uint64_t b = 0; b < V.rows; b += SV_CHUNK) items.push_back({b, std::min(V.rows, b + SV_CHUNK), true});
    for (uint64_t b = 0; b < R.nblocks; b++) {
        if (r_pr.zmax(b) <= pthr) continue;
        uint64_t lo = R.block_begin(b), hi = R.block_end(b);
        uint64_t half = lo + (hi - lo) / 2;  // two items per block for load balance
        if (half > lo) items.push_back({lo, half, false});
        items.push_back({half, hi, false});
    }
    const int TT = (int)std::max<size_t>(1, std::min<size_t>((size_t)T, items.size()));
    std::vector<uint32_t*> tcnt(TT, nullptr);

    parallel_for(items.size(), TT, [&](size_t it, int tid) {
        const Item w = items[it];
        if (w.svc) {
            auto mark = [&](int64_t key) {
                uint32_t s;
                if (direct) {
                    uint64_t idx = (uint64_t)(key - dmin);
                    if (idx >= range) return;
                    s = slot_direct[idx];
                } else {
                    s = kh.get(key);
                }
                if (s) __atomic_store_n(&served_p[s], (uint8_t)1, __ATOMIC_RELAXED);
            };
            v_pump.visit([&](auto vp) { v_cost.visit([&](auto vc) {
                if (kind_dict) {
                    v_kind.visit_codes([&](auto kc) {
                        for (uint64_t i = w.b; i < w.e; i++)
                            if (kc[i] == (uint64_t)kind_code && (uint64_t)vc[i] >= cost_lo) mark(v_pump.base + (int64_t)vp[i]);
                    });
                } else {
                    for (uint64_t i = w.b; i < w.e; i++)
                        if ((uint64_t)vc[i] >= cost_lo && v_kind.str(i) == kind) mark(v_pump.base + (int64_t)vp[i]);
                }
            }); });
            return;
        }
        uint32_t*& cnt = tcnt[tid];
        if (!cnt) cnt = (uint32_t*)calloc(Q + 1, sizeof(uint32_t));
        uint32_t* c = cnt;
        r_pump.visit([&](auto rp) { r_pr.visit([&](auto pr) {
            using PT = std::remove_cv_t<std::remove_reference_t<decltype(pr[0])>>;
            const PT plo = (PT)pr_lo;
            if (direct) {
                const uint32_t* sd = slot_direct;
                for (uint64_t i = w.b; i < w.e; i++) {
                    uint32_t s = sd[(int64_t)rp[i] - r_off];
                    if (s && pr[i] >= plo) c[s]++;
                }
            } else {
                for (uint64_t i = w.b; i < w.e; i++) {
                    if (pr[i] >= plo) {
                        uint32_t s = kh.get(r_pump.base + (int64_t)rp[i]);
                        if (s) c[s]++;
                    }
                }
            }
        }); });
    });

    // ---------------- 3. merge + top-K ----------------
    std::vector<uint32_t*> cs;
    for (auto p : tcnt) if (p) cs.push_back(p);
    std::vector<Top> top;
    auto scan_slots = [&](uint32_t s0, uint32_t s1, std::vector<Top>& tp) {
        for (uint32_t s = s0; s < s1; s++) {
            if (!served_p[s]) continue;
            uint64_t tot = 0;
            for (auto p : cs) tot += p[s];
            if (tot) push_top(tp, Top{tot, slot_key[s], s}, K);
        }
    };
    if (Q < 65536 || TT == 1) {
        scan_slots(1, Q + 1, top);
    } else {
        int parts = TT * 4;
        std::vector<std::vector<Top>> pt(parts);
        parallel_for(parts, TT, [&](size_t p, int) {
            uint32_t s0 = 1 + (uint32_t)((uint64_t)Q * p / parts), s1 = 1 + (uint32_t)((uint64_t)Q * (p + 1) / parts);
            scan_slots(s0, s1, pt[p]);
        });
        for (auto& v : pt) for (auto& x : v) push_top(top, x, K);
    }

    char buf[64];
    for (auto& t : top) {
        char* e = format_int(t.key, buf);
        out.append(buf, e);
        out.push_back('|');
        out.append(p_model.str(slot_row[t.slot]));
        out.push_back('|');
        e = format_int((int64_t)t.cnt, buf);
        out.append(buf, e);
        out.push_back('\n');
    }
    finish();
}
