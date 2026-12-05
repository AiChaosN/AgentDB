#include "store.h"
#include <cstdio>
#include <cstring>
#include <algorithm>
#include <unordered_map>
#include <vector>
#include <string>
using namespace agentdb;

// Parse decimal text to cents, rounding half away from zero (DuckDB CAST semantics).
static bool parse_dec(const char* s, int64_t& out) {
    while (*s == ' ') s++;
    bool neg = false; if (*s == '-' || *s == '+') { neg = *s == '-'; s++; }
    __int128 ip = 0; int nd = 0;
    while (*s >= '0' && *s <= '9') { ip = ip * 10 + (*s - '0'); s++; nd++; if (ip > (__int128)1e30) return false; }
    int64_t frac = 0; int fd = 0; bool roundup = false;
    if (*s == '.') { s++; while (*s >= '0' && *s <= '9') { if (fd < 2) frac = frac * 10 + (*s - '0'); else if (fd == 2) roundup = *s >= '5'; fd++; s++; nd++; } }
    while (*s == ' ') s++;
    if (*s || nd == 0) return false;
    while (fd < 2) { frac *= 10; fd++; }
    __int128 v = ip * 100 + frac + (roundup ? 1 : 0);
    if (v > (__int128)4e18) v = (__int128)4e18;
    out = neg ? -(int64_t)v : (int64_t)v; return true;
}

int main(int argc, char** argv) {
    if (argc < 8) { fprintf(stderr, "usage: query <store> <threads> p1..p5\n"); return 2; }
    std::string dir = argv[1]; int T = std::max(1, atoi(argv[2]));
    std::string prefix = argv[3];
    int64_t inst_before = date(argv[4]);
    int64_t pth, cth;
    if (!parse_dec(argv[5], pth) || !parse_dec(argv[7], cth)) { fprintf(stderr, "bad decimal\n"); return 2; }
    std::string kind = argv[6];

    Store st = Store::open(dir);
    const Table &R = st.table("reading"), &P = st.table("pump"), &V = st.table("service");
    const Column &p_id = P.col("p_id"), &p_model = P.col("p_model"), &p_inst = P.col("p_installed");
    const Column &v_pump = V.col("v_pump"), &v_kind = V.col("v_kind"), &v_cost = V.col("v_cost");
    const Column &r_pump = R.col("r_pump"), &r_pres = R.col("r_pressure");

    // 1. pump rows passing model prefix + installed
    std::vector<uint8_t> pq(P.rows, 0);
    auto sw = [&](std::string_view m) { return m.size() >= prefix.size() && memcmp(m.data(), prefix.data(), prefix.size()) == 0; };
    std::vector<uint8_t> model_ok;
    if (p_model.enc == Enc::Dict) {
        model_ok.resize(p_model.dict_size);
        for (uint32_t c = 0; c < p_model.dict_size; c++) model_ok[c] = sw(p_model.dict_entry(c));
    }
    size_t npq = 0;
    for (uint64_t i = 0; i < P.rows; i++) {
        bool ok = (p_model.enc == Enc::Dict) ? model_ok[p_model.code(i)] : sw(p_model.str(i));
        if (ok && p_inst.get(i) < inst_before) { pq[i] = 1; npq++; }
    }

    // 2. services: kind match and cost > threshold -> mark pump
    bool pdense = p_id.dense;
    fprintf(stderr, "PATH p_id_dense=%s\n", pdense ? "fast" : "general");
    std::vector<int64_t> pids;  // general path: sorted ids (pump sorted by p_id = sort key)
    if (!pdense) { pids.resize(P.rows); for (uint64_t i = 0; i < P.rows; i++) pids[i] = p_id.get(i); }
    auto prow = [&](int64_t id) -> int64_t {
        if (pdense) { int64_t r = id - p_id.base; return (r >= 0 && (uint64_t)r < P.rows) ? r : -1; }
        auto it = std::lower_bound(pids.begin(), pids.end(), id);
        return (it != pids.end() && *it == id) ? it - pids.begin() : -1;
    };
    std::vector<uint8_t> sel(P.rows, 0);
    size_t nsel = 0;
    if (npq > 0 && V.rows > 0) {
        std::vector<uint8_t> kind_ok;
        bool dk = v_kind.enc == Enc::Dict;
        int64_t kcode = -1;
        if (dk) kcode = v_kind.find_code(kind);
        if (!dk || kcode >= 0) {
            for (uint64_t i = 0; i < V.rows; i++) {
                if (dk ? (int64_t)v_kind.code(i) != kcode : v_kind.str(i) != std::string_view(kind)) continue;
                if (v_cost.get(i) <= cth) continue;
                int64_t r = prow(v_pump.get(i));
                if (r >= 0 && pq[r] && !sel[r]) { sel[r] = 1; nsel++; }
            }
        }
    }

    // 3. selected pumps -> slot indexed by stored r_pump value
    std::vector<uint64_t> selrows;
    for (uint64_t i = 0; i < P.rows; i++) if (sel[i]) selrows.push_back(i);
    size_t K = selrows.size();
    std::vector<uint64_t> total(K, 0);
    bool rfast = R.rows > 0 && (uint64_t)(r_pump.max - r_pump.base) < (1ull << 28);
    fprintf(stderr, "PATH r_pump_range_small=%s\n", rfast ? "fast" : "general");
    // pressure threshold in stored domain
    bool any = K > 0 && R.rows > 0 && pth < r_pres.max;
    if (any) {
        int64_t tl = std::max(pth, r_pres.min - 1);
        uint64_t tstored = (uint64_t)(tl - r_pres.base);  // stored > tstored  (tl >= min-1 >= base-1)
        bool all_pass = pth < r_pres.min;
        std::vector<std::vector<uint64_t>> cnt(T, std::vector<uint64_t>(K, 0));
        if (rfast) {
            std::vector<int32_t> slot((size_t)(r_pump.max - r_pump.base) + 1, -1);
            for (size_t k = 0; k < K; k++) {
                int64_t id = p_id.get(selrows[k]);
                if (id >= r_pump.min && id <= r_pump.max) slot[id - r_pump.base] = (int32_t)k;
            }
            const int32_t* sl = slot.data();
            parallel_blocks(R, T, [&](size_t b, uint64_t s, uint64_t e, int tid) {
                if (r_pres.zmax(b) <= pth) return;
                uint64_t* c = cnt[tid].data();
                r_pump.visit([&](auto pp) { r_pres.visit([&](auto pr) {
                    if (all_pass || r_pres.zmin(b) > pth) {
                        for (uint64_t i = s; i < e; i++) { int32_t k = sl[(uint64_t)pp[i]]; if (k >= 0) c[k]++; }
                    } else {
                        for (uint64_t i = s; i < e; i++) {
                            if ((uint64_t)pr[i] > tstored) { int32_t k = sl[(uint64_t)pp[i]]; if (k >= 0) c[k]++; }
                        }
                    }
                }); });
            });
        } else {
            std::unordered_map<int64_t, int32_t> slot;
            for (size_t k = 0; k < K; k++) slot[p_id.get(selrows[k])] = (int32_t)k;
            parallel_blocks(R, T, [&](size_t b, uint64_t s, uint64_t e, int tid) {
                if (r_pres.zmax(b) <= pth) return;
                uint64_t* c = cnt[tid].data();
                r_pump.visit([&](auto pp) { r_pres.visit([&](auto pr) {
                    for (uint64_t i = s; i < e; i++) {
                        if (all_pass || (uint64_t)pr[i] > tstored) {
                            auto it = slot.find(r_pump.base + (int64_t)pp[i]);
                            if (it != slot.end()) c[it->second]++;
                        }
                    }
                }); });
            });
        }
        for (int t = 0; t < T; t++) for (size_t k = 0; k < K; k++) total[k] += cnt[t][k];
    }

    struct G { int64_t id; uint64_t n; uint64_t row; };
    std::vector<G> gs;
    for (size_t k = 0; k < K; k++) if (total[k]) gs.push_back({p_id.get(selrows[k]), total[k], selrows[k]});
    auto cmp = [](const G& a, const G& b) { return a.n != b.n ? a.n > b.n : a.id < b.id; };
    size_t L = std::min<size_t>(20, gs.size());
    std::partial_sort(gs.begin(), gs.begin() + L, gs.end(), cmp);
    std::string out;
    char buf[64];
    for (size_t i = 0; i < L; i++) {
        out.append(buf, format_int(gs[i].id, buf) - buf); out += '|';
        out += p_model.str(gs[i].row); out += '|';
        out.append(buf, format_int((int64_t)gs[i].n, buf) - buf); out += '\n';
    }
    fwrite(out.data(), 1, out.size(), stdout);
    return 0;
}
