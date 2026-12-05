// U1: monthly energy and flow per region for readings in one pump state, day range [$2, $3).
// ./query <store_dir> <num_threads> <state> <day_from> <day_to>
#include "/path/to/AgentDB/ProbeExp/b3_pumps/published/store.h"

#include <charconv>
#include <unordered_map>

using namespace agentdb;

static void die_assume(const char* what) {
    fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    exit(3);
}

// key value -> row of a table whose key column is unique (PK). Dense: arithmetic; small range: array; else hash.
struct KeyIndex {
    int mode = 0;  // 0 dense, 1 array, 2 hash
    int64_t base = 0;
    std::vector<int64_t> arr;
    std::unordered_map<int64_t, int64_t> h;
    void build(const Column& k) {
        if (k.dense && k.enc == Enc::Seq) { mode = 0; base = k.base; return; }
        if (k.rows && (uint64_t)(k.max - k.min) < (1ull << 26)) {
            mode = 1; base = k.min;
            arr.assign((size_t)(k.max - k.min + 1), -1);
            k.visit([&](auto p) { for (uint64_t i = 0; i < k.rows; i++) arr[(size_t)((int64_t)p[i] + k.base - base)] = (int64_t)i; });
            return;
        }
        mode = 2;
        h.reserve(k.rows * 2);
        k.visit([&](auto p) { for (uint64_t i = 0; i < k.rows; i++) h[k.base + (int64_t)p[i]] = (int64_t)i; });
    }
    int64_t row(int64_t v) const {
        if (mode == 0) return v - base;
        if (mode == 1) return (v >= base && (uint64_t)(v - base) < arr.size()) ? arr[(size_t)(v - base)] : -1;
        auto it = h.find(v);
        return it == h.end() ? -1 : it->second;
    }
};

struct Seg { int32_t y; uint32_t m; uint64_t b, e; };
struct Item { uint32_t seg; uint64_t b, e; };

int main(int argc, char** argv) {
    if (argc < 6) { fprintf(stderr, "usage: %s <store_dir> <num_threads> <state> <from> <to>\n", argv[0]); return 2; }
    const std::string dir = argv[1];
    int T = std::max(1, atoi(argv[2]));
    const std::string state = argv[3];
    const std::string p2 = argv[4], p3 = argv[5];
    if (p2.size() < 10 || p3.size() < 10) { fprintf(stderr, "bad date parameter\n"); return 2; }
    const int64_t d_from = date(p2.c_str()), d_to = date(p3.c_str());

    // r_state is CHAR(1): a parameter that is not exactly one byte matches nothing.
    if (state.size() != 1 || d_to <= d_from) return 0;
    const uint8_t sc = (uint8_t)state[0];

    Store st = Store::open(dir);
    const Table &R = st.table("reading"), &P = st.table("pump"), &S = st.table("site");
    const Column &r_day = R.col("r_day"), &r_pump = R.col("r_pump"), &r_state = R.col("r_state"),
                 &r_power = R.col("r_power"), &r_flow = R.col("r_flow");
    const Column &p_id = P.col("p_id"), &p_site = P.col("p_site"), &s_id = S.col("s_id"), &s_region = S.col("s_region");

    if (r_state.enc != Enc::Char1) die_assume("r_state is not Char1-encoded");
    if (!r_pump.is_numeric() || !r_power.is_numeric() || !r_flow.is_numeric() || !r_day.is_numeric() ||
        !p_id.is_numeric() || !p_site.is_numeric() || !s_id.is_numeric())
        die_assume("numeric column not numeric");
    if (s_region.enc != Enc::Dict && s_region.enc != Enc::Plain) die_assume("s_region is not a string column");

    // Fact: per-byte counts of r_state. Zero rows with this byte -> empty result without a scan.
    if (R.rows == 0 || r_state.counts == nullptr || r_state.counts[sc] == 0) {
        fprintf(stderr, "PATH r_state_count_zero=fast\n");
        return 0;
    }
    fprintf(stderr, "PATH r_state_count_zero=general\n");
    if (d_to <= r_day.min || d_from > r_day.max) return 0;

    // ---- region rank per site row (rank order == ORDER BY s_region order, memcmp) ----
    std::vector<uint32_t> site_rank(S.rows);
    std::vector<std::string_view> reg_names;
    if (s_region.enc == Enc::Dict) {
        fprintf(stderr, "PATH s_region_dict=fast\n");
        for (uint32_t c = 0; c < s_region.dict_size; c++) reg_names.push_back(s_region.dict_entry(c));
        s_region.visit_codes([&](auto codes) { for (uint64_t i = 0; i < S.rows; i++) site_rank[i] = codes[i]; });
    } else {
        fprintf(stderr, "PATH s_region_dict=general\n");
        std::vector<std::string_view> v(S.rows);
        for (uint64_t i = 0; i < S.rows; i++) v[i] = s_region.str(i);
        reg_names = v;
        std::sort(reg_names.begin(), reg_names.end());
        reg_names.erase(std::unique(reg_names.begin(), reg_names.end()), reg_names.end());
        for (uint64_t i = 0; i < S.rows; i++)
            site_rank[i] = (uint32_t)(std::lower_bound(reg_names.begin(), reg_names.end(), v[i]) - reg_names.begin());
    }
    const uint32_t nreg = (uint32_t)std::max<size_t>(1, reg_names.size());

    // ---- site key index ----
    KeyIndex sidx; sidx.build(s_id);
    fprintf(stderr, "PATH s_id_dense=%s\n", sidx.mode == 0 ? "fast" : "general");

    // ---- r_pump stored value -> region rank (direct array over [r_pump.min, r_pump.max]) ----
    const int64_t rp_min = r_pump.min, rp_max = r_pump.max;
    const bool pump_array = (uint64_t)(rp_max - rp_min) < (1ull << 28);
    fprintf(stderr, "PATH r_pump_range_array=%s\n", pump_array ? "fast" : "general");
    fprintf(stderr, "PATH p_id_dense=%s\n", (p_id.dense && p_id.enc == Enc::Seq) ? "fast" : "general");
    std::vector<uint32_t> reg_of_pv;                 // index: r_pump stored value - (rp_min - r_pump.base)
    std::unordered_map<int64_t, uint32_t> reg_of_pump_h;
    const uint32_t BAD = nreg;   // trash group: a reading whose pump does not exist (FK guarantee broken)
    {
        auto site_reg = [&](int64_t sv) -> uint32_t {
            int64_t sr = sidx.row(sv);
            if (sr < 0 || (uint64_t)sr >= S.rows) die_assume("p_site references a missing site");
            return site_rank[(size_t)sr];
        };
        if (pump_array) reg_of_pv.assign((size_t)(rp_max - rp_min + 1), BAD);
        else reg_of_pump_h.reserve(P.rows * 2);
        p_id.visit([&](auto pid) { p_site.visit([&](auto ps) {
            for (uint64_t i = 0; i < P.rows; i++) {
                int64_t v = p_id.base + (int64_t)pid[i];
                if (v < rp_min || v > rp_max) continue;
                uint32_t g = site_reg(p_site.base + (int64_t)ps[i]);
                if (pump_array) reg_of_pv[(size_t)(v - rp_min)] = g; else reg_of_pump_h[v] = g;
            }
        }); });
    }
    const int64_t pv_off = rp_min - r_pump.base;   // stored value of rp_min

    // ---- accumulators ----
    auto run = [&](std::vector<Seg>& segs, std::vector<Item>& items, bool sorted_path,
                   const std::vector<uint32_t>& mon_of_day, int64_t day_lo) {
        const size_t nseg = segs.size();
        const size_t G = nseg * nreg;
        int64_t* gcnt = (int64_t*)calloc(G, sizeof(int64_t));
        int64_t* gpw = (int64_t*)calloc(G, sizeof(int64_t));
        int64_t* gfl = (int64_t*)calloc(G, sizeof(int64_t));
        if (!gcnt || !gpw || !gfl) die_assume("out of memory for group arrays");
        const int Teff = (int)std::min<size_t>((size_t)T, std::max<size_t>(1, items.size()));
        std::atomic<bool> missing{false};
        // per-thread local accumulators (sorted path: indexed by region, flushed per item)
        parallel_for(items.size(), Teff, [&](size_t it, int) {
            thread_local std::vector<int64_t> lc, lp, lf;
            const Item& I = items[it];
            const uint64_t b = I.b, e = I.e;
            if (sorted_path) {
                if (lc.size() != nreg + 1) { lc.assign(nreg + 1, 0); lp.assign(nreg + 1, 0); lf.assign(nreg + 1, 0); }
                int64_t* c = lc.data(); int64_t* pw = lp.data(); int64_t* fl = lf.data();
                const uint8_t* s = (const uint8_t*)r_state.data;
                r_pump.visit([&](auto pump) { r_power.visit([&](auto pow) { r_flow.visit([&](auto flow) {
                    if (pump_array) {
                        const uint32_t* rg = reg_of_pv.data();
                        for (uint64_t i = b; i < e; i++) {
                            if (s[i] != sc) continue;
                            uint32_t g = rg[(int64_t)pump[i] - pv_off];
                            c[g]++; pw[g] += (int64_t)pow[i]; fl[g] += (int64_t)flow[i];
                        }
                    } else {
                        for (uint64_t i = b; i < e; i++) {
                            if (s[i] != sc) continue;
                            auto f = reg_of_pump_h.find(r_pump.base + (int64_t)pump[i]);
                            if (f == reg_of_pump_h.end()) { missing = true; continue; }
                            uint32_t g = f->second;
                            c[g]++; pw[g] += (int64_t)pow[i]; fl[g] += (int64_t)flow[i];
                        }
                    }
                }); }); });
                if (c[nreg]) { missing = true; c[nreg] = 0; }
                const size_t off = (size_t)I.seg * nreg;
                for (uint32_t g = 0; g < nreg; g++) {
                    if (!c[g]) continue;
                    __atomic_fetch_add(&gcnt[off + g], c[g], __ATOMIC_RELAXED);
                    __atomic_fetch_add(&gpw[off + g], pw[g] + r_power.base * c[g], __ATOMIC_RELAXED);
                    __atomic_fetch_add(&gfl[off + g], fl[g] + r_flow.base * c[g], __ATOMIC_RELAXED);
                    c[g] = 0; pw[g] = 0; fl[g] = 0;
                }
            } else {
                // general: rows of one zone-map block, any order; filter day per row
                const uint8_t* s = (const uint8_t*)r_state.data;
                r_pump.visit([&](auto pump) { r_power.visit([&](auto pow) { r_flow.visit([&](auto flow) { r_day.visit([&](auto day) {
                    for (uint64_t i = b; i < e; i++) {
                        if (s[i] != sc) continue;
                        int64_t d = r_day.base + (int64_t)day[i];
                        if (d < d_from || d >= d_to) continue;
                        uint32_t g;
                        if (pump_array) g = reg_of_pv[(size_t)((int64_t)pump[i] - pv_off)];
                        else {
                            auto f = reg_of_pump_h.find(r_pump.base + (int64_t)pump[i]);
                            if (f == reg_of_pump_h.end()) { missing = true; continue; }
                            g = f->second;
                        }
                        if (g == BAD) { missing = true; continue; }
                        size_t k = (size_t)mon_of_day[(size_t)(d - day_lo)] * nreg + g;
                        __atomic_fetch_add(&gcnt[k], 1, __ATOMIC_RELAXED);
                        __atomic_fetch_add(&gpw[k], r_power.base + (int64_t)pow[i], __ATOMIC_RELAXED);
                        __atomic_fetch_add(&gfl[k], r_flow.base + (int64_t)flow[i], __ATOMIC_RELAXED);
                    }
                }); }); }); });
            }
        });
        if (missing) die_assume("r_pump references a missing pump");
        // ---- output: ORDER BY region, yr, mo (segments are in ascending month order) ----
        std::string out;
        out.reserve(64 * 1024);
        char buf[64];
        for (uint32_t g = 0; g < nreg; g++) {
            for (size_t sgi = 0; sgi < nseg; sgi++) {
                size_t k = sgi * nreg + g;
                if (!gcnt[k]) continue;
                out.append(reg_names[g].data(), reg_names[g].size());
                out.push_back('|');
                char* o = format_int(segs[sgi].y, buf); *o++ = '|';
                o = format_int(segs[sgi].m, o); *o++ = '|';
                o = format_int(gcnt[k], o); *o++ = '|';
                o = format_int(gpw[k], o); *o++ = '|';
                out.append(buf, o - buf);
                double avg = (double)((long double)gfl[k] / ((long double)gcnt[k] * 100.0L));
                auto r = std::to_chars(buf, buf + sizeof buf, avg);
                out.append(buf, r.ptr - buf);
                out.push_back('\n');
            }
        }
        fwrite(out.data(), 1, out.size(), stdout);
        free(gcnt); free(gpw); free(gfl);
    };

    const bool sorted_fast = !R.sort_key.empty() && R.sort_key[0] == "r_day" && r_day.sorted;
    fprintf(stderr, "PATH r_day_sorted=%s\n", sorted_fast ? "fast" : "general");
    if (sorted_fast) {
        uint64_t lo = r_day.lower_bound_row(d_from), hi = r_day.lower_bound_row(d_to);
        std::vector<Seg> segs;
        for (uint64_t row = lo; row < hi;) {
            int64_t d = r_day.get(row);
            Ymd c = civil_from_days(d);
            int64_t nxt = c.m == 12 ? days_from_civil(c.y + 1, 1, 1) : days_from_civil(c.y, c.m + 1, 1);
            uint64_t e = std::min(hi, r_day.lower_bound_row(nxt));
            segs.push_back({c.y, c.m, row, e});
            row = e;
        }
        const uint64_t total = hi - lo;
        uint64_t chunk = total / ((uint64_t)T * 4);
        chunk = std::max<uint64_t>(8192, std::min<uint64_t>(65536, chunk));
        std::vector<Item> items;
        for (uint32_t si = 0; si < segs.size(); si++)
            for (uint64_t b = segs[si].b; b < segs[si].e; b += chunk)
                items.push_back({si, b, std::min(segs[si].e, b + chunk)});
        std::vector<uint32_t> dummy;
        run(segs, items, true, dummy, 0);
    } else {
        // general: scan blocks whose r_day zone map overlaps [d_from, d_to); month index via day lookup table
        int64_t day_lo = std::max(d_from, r_day.min), day_hi = std::min(d_to - 1, r_day.max);
        std::vector<Seg> segs;
        std::vector<uint32_t> mon_of_day((size_t)(day_hi - day_lo + 1));
        for (int64_t d = day_lo; d <= day_hi; d++) {
            Ymd c = civil_from_days(d);
            if (segs.empty() || segs.back().y != c.y || segs.back().m != c.m) segs.push_back({c.y, c.m, 0, 0});
            mon_of_day[(size_t)(d - day_lo)] = (uint32_t)(segs.size() - 1);
        }
        std::vector<Item> items;
        for (uint64_t bk = 0; bk < R.nblocks; bk++) {
            if (r_day.zmax(bk) < d_from || r_day.zmin(bk) >= d_to) continue;
            items.push_back({0, R.block_begin(bk), R.block_end(bk)});
        }
        run(segs, items, false, mon_of_day, day_lo);
    }
    return 0;
}
