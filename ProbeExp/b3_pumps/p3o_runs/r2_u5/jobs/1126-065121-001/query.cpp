#include "/path/to/AgentDB/ProbeExp/b3_pumps/published/store.h"
#include <map>
#include <cmath>
using namespace agentdb;

static bool parse_date(const char* s, int64_t& out) {
    // YYYY-MM-DD
    if (strlen(s) < 10) return false;
    out = date(s);
    return true;
}

int main(int argc, char** argv) {
    if (argc < 5) { fprintf(stderr, "usage: query <store> <threads> <text> <since>\n"); return 2; }
    std::string dir = argv[1];
    int T = std::max(1, atoi(argv[2]));
    std::string needle = argv[3];
    int64_t since;
    if (!parse_date(argv[4], since)) { fprintf(stderr, "bad date\n"); return 2; }

    Store st = Store::open(dir);
    const Table &R = st.table("reading"), &P = st.table("pump");
    const Column &r_pump = R.col("r_pump"), &r_day = R.col("r_day"), &r_note = R.col("r_note"),
                 &r_pres = R.col("r_pressure");
    const Column &p_id = P.col("p_id"), &p_fw = P.col("p_fw");

    // ---- groups: fw_major per pump row ----
    std::vector<std::string> fwmaj_of_pump(P.rows);
    std::map<std::string, uint32_t> gmap;
    auto major = [](std::string_view s) { size_t k = s.find('.'); return std::string(k == std::string_view::npos ? s : s.substr(0, k)); };
    std::vector<uint32_t> grp(P.rows);
    if (p_fw.enc == Enc::Dict) {
        std::vector<std::string> mj(p_fw.dict_size);
        for (uint32_t c = 0; c < p_fw.dict_size; c++) { mj[c] = major(p_fw.dict_entry(c)); gmap.emplace(mj[c], 0); }
        uint32_t g = 0; for (auto& kv : gmap) kv.second = g++;
        std::vector<uint32_t> gc(p_fw.dict_size);
        for (uint32_t c = 0; c < p_fw.dict_size; c++) gc[c] = gmap[mj[c]];
        p_fw.visit_codes([&](auto codes) { for (uint64_t i = 0; i < P.rows; i++) grp[i] = gc[codes[i]]; });
    } else {
        for (uint64_t i = 0; i < P.rows; i++) { fwmaj_of_pump[i] = major(p_fw.str(i)); gmap.emplace(fwmaj_of_pump[i], 0); }
        uint32_t g = 0; for (auto& kv : gmap) kv.second = g++;
        for (uint64_t i = 0; i < P.rows; i++) grp[i] = gmap[fwmaj_of_pump[i]];
    }
    std::vector<std::string> gname(gmap.size());
    for (auto& kv : gmap) gname[kv.second] = kv.first;
    const size_t G = gname.size();

    // ---- pump id -> row ----
    bool pdense = p_id.dense;
    fprintf(stderr, "PATH p_id_dense=%s\n", pdense ? "fast" : "general");
    std::unordered_map<int64_t, uint32_t> idrow;
    if (!pdense) { idrow.reserve(P.rows * 2); for (uint64_t i = 0; i < P.rows; i++) idrow[p_id.get(i)] = (uint32_t)i; }

    // ---- date range ----
    uint64_t lo = 0, hi = R.rows;
    bool dsorted = r_day.sorted;
    fprintf(stderr, "PATH r_day_sorted=%s\n", dsorted ? "fast" : "general");
    if (dsorted) lo = r_day.lower_bound_row(since);

    // ---- note predicate ----
    bool ndict = r_note.enc == Enc::Dict;
    fprintf(stderr, "PATH r_note_dict=%s\n", ndict ? "fast" : "general");
    std::vector<uint8_t> note_ok;
    bool all_ok = true, none_ok = true;
    if (ndict) {
        note_ok.resize(r_note.dict_size);
        for (uint32_t c = 0; c < r_note.dict_size; c++) {
            note_ok[c] = r_note.dict_entry(c).find(needle) != std::string_view::npos;
            if (note_ok[c]) none_ok = false; else all_ok = false;
        }
    } else {
        all_ok = needle.empty(); none_ok = false;
    }

    std::vector<uint8_t> seen(P.rows, 0);
    int nT = T;
    std::vector<std::vector<int64_t>> tcnt(nT, std::vector<int64_t>(G, 0)), tsum(nT, std::vector<int64_t>(G, 0));
    const uint64_t CH = 65536;
    uint64_t nch = hi > lo ? (hi - lo + CH - 1) / CH : 0;
    if (none_ok) nch = 0;
    const int64_t pbase = r_pump.base - p_id.base;
    parallel_for(nch, nT, [&](size_t ci, int tid) {
        uint64_t b = lo + ci * CH, e = std::min(hi, b + CH);
        int64_t* cnt = tcnt[tid].data(); int64_t* sum = tsum[tid].data();
        int64_t baseadd = 0; (void)baseadd;
        r_pump.visit([&](auto pump) { r_pres.visit([&](auto pres) {
            auto body = [&](auto notefn, auto dayfn) {
                for (uint64_t i = b; i < e; i++) {
                    if (!dayfn(i) || !notefn(i)) continue;
                    uint64_t pr;
                    if (pdense) pr = (uint64_t)(pbase + (int64_t)pump[i]);
                    else pr = idrow.at(r_pump.base + (int64_t)pump[i]);
                    uint32_t g = grp[pr];
                    cnt[g]++; sum[g] += (int64_t)pres[i];
                    if (!__atomic_load_n(&seen[pr], __ATOMIC_RELAXED)) __atomic_store_n(&seen[pr], (uint8_t)1, __ATOMIC_RELAXED);
                }
            };
            auto dayall = [](uint64_t) { return true; };
            auto daychk = [&](uint64_t i) { return r_day.get(i) >= since; };
            auto run = [&](auto notefn) { if (dsorted) body(notefn, dayall); else body(notefn, daychk); };
            if (all_ok) run([](uint64_t) { return true; });
            else if (ndict) r_note.visit_codes([&](auto codes) { const uint8_t* ok = note_ok.data(); run([&](uint64_t i) { return ok[codes[i]] != 0; }); });
            else run([&](uint64_t i) { return r_note.str(i).find(needle) != std::string_view::npos; });
        }); });
    });
    std::vector<int64_t> cnt(G, 0), sum(G, 0), pumps(G, 0);
    for (int t = 0; t < nT; t++) for (size_t g = 0; g < G; g++) { cnt[g] += tcnt[t][g]; sum[g] += tsum[t][g]; }
    for (uint64_t i = 0; i < P.rows; i++) if (seen[i]) pumps[grp[i]]++;
    std::vector<uint32_t> ord;
    for (size_t g = 0; g < G; g++) if (cnt[g]) ord.push_back((uint32_t)g);
    std::sort(ord.begin(), ord.end(), [&](uint32_t a, uint32_t b) { return cnt[a] != cnt[b] ? cnt[a] > cnt[b] : a < b; });
    std::string out;
    char buf[64];
    for (uint32_t g : ord) {
        long double s = (long double)sum[g] + (long double)r_pres.base * cnt[g];
        double avg = (double)s / ((double)cnt[g] * 100.0);
        int n = snprintf(buf, sizeof buf, "|%lld|%lld|%.17g\n", (long long)cnt[g], (long long)pumps[g], avg);
        out += gname[g]; out.append(buf, n);
    }
    fwrite(out.data(), 1, out.size(), stdout);
    return 0;
}
