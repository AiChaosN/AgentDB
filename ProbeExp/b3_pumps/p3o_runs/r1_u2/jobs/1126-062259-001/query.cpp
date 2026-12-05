#include "store.h"
#include <unordered_map>
using namespace agentdb;

static bool parse_dec(const char* s, int64_t& out) {
    // [-]digits[.d[d]] -> cents
    bool neg = false; if (*s == '-') { neg = true; s++; } else if (*s == '+') s++;
    int64_t ip = 0; bool any = false;
    while (*s >= '0' && *s <= '9') { ip = ip * 10 + (*s - '0'); s++; any = true; if (ip > (int64_t)1e15) return false; }
    int64_t fr = 0; int nd = 0;
    if (*s == '.') { s++; while (*s >= '0' && *s <= '9') { if (nd < 2) { fr = fr * 10 + (*s - '0'); nd++; } else if (*s != '0') return false; s++; any = true; } }
    if (*s || !any) return false;
    while (nd < 2) { fr *= 10; nd++; }
    out = ip * 100 + fr; if (neg) out = -out; return true;
}

int main(int argc, char** argv) {
    if (argc < 8) { fprintf(stderr, "usage: query <store> <threads> p1..p5\n"); return 2; }
    std::string dir = argv[1];
    int T = std::max(1, atoi(argv[2]));
    std::string_view prefix(argv[3]);
    const char* ds = argv[4];
    if (strlen(ds) != 10) { fprintf(stderr, "bad date\n"); return 2; }
    int64_t inst_before = date(ds);
    int64_t pthr, cthr;
    if (!parse_dec(argv[5], pthr) || !parse_dec(argv[7], cthr)) { fprintf(stderr, "bad decimal\n"); return 2; }
    std::string_view kind(argv[6]);

    Store st = Store::open(dir);
    const Table &P = st.table("pump"), &R = st.table("reading"), &V = st.table("service");
    const Column &p_id = P.col("p_id"), &p_model = P.col("p_model"), &p_inst = P.col("p_installed");
    const Column &r_pump = R.col("r_pump"), &r_pres = R.col("r_pressure");
    const Column &v_pump = V.col("v_pump"), &v_kind = V.col("v_kind"), &v_cost = V.col("v_cost");

    // ---- pump predicate, per pump row ----
    std::vector<uint8_t> pok(P.rows, 0);
    bool model_dict = p_model.enc == Enc::Dict;
    fprintf(stderr, "PATH p_model_dict=%s\n", model_dict ? "fast" : "general");
    auto sw = [&](std::string_view m) { return m.size() >= prefix.size() && memcmp(m.data(), prefix.data(), prefix.size()) == 0; };
    if (model_dict) {
        std::vector<uint8_t> cok(p_model.dict_size);
        for (uint32_t c = 0; c < p_model.dict_size; c++) cok[c] = sw(p_model.dict_entry(c));
        p_model.visit_codes([&](auto codes) { for (uint64_t i = 0; i < P.rows; i++) pok[i] = cok[codes[i]]; });
    } else {
        for (uint64_t i = 0; i < P.rows; i++) pok[i] = sw(p_model.str(i));
    }
    p_inst.visit([&](auto p) {
        for (uint64_t i = 0; i < P.rows; i++) pok[i] &= (p_inst.base + (int64_t)p[i]) < inst_before;
    });

    // ---- id -> pump row mapping ----
    // fast: id-indexed array over [p_id.min, p_id.max] (dense => identity); general: hash map
    bool pid_dense = p_id.dense;
    fprintf(stderr, "PATH p_id_dense=%s\n", pid_dense ? "fast" : "general");
    int64_t pmin = p_id.min;
    uint64_t prange = P.rows ? (uint64_t)(p_id.max - p_id.min) + 1 : 0;
    bool arr_map = pid_dense || (P.rows && prange <= 4 * P.rows + (1u << 20));
    if (!pid_dense) fprintf(stderr, "PATH p_id_small_range=%s\n", arr_map ? "fast" : "general");
    std::vector<uint32_t> id2row;  // row+1, 0 = none (non-dense array path)
    std::unordered_map<int64_t, uint32_t> id2row_h;
    if (!pid_dense) {
        if (arr_map) { id2row.assign(prange, 0); for (uint64_t i = 0; i < P.rows; i++) id2row[p_id.get(i) - pmin] = (uint32_t)(i + 1); }
        else { id2row_h.reserve(P.rows * 2); for (uint64_t i = 0; i < P.rows; i++) id2row_h[p_id.get(i)] = (uint32_t)i; }
    }
    auto row_of = [&](int64_t id) -> int64_t {
        if (pid_dense) return id - pmin;
        if (arr_map) { int64_t k = id - pmin; if (k < 0 || (uint64_t)k >= prange) return -1; return (int64_t)id2row[k] - 1; }
        auto it = id2row_h.find(id); return it == id2row_h.end() ? -1 : it->second;
    };

    // ---- service semi-join ----
    std::vector<uint8_t> svc(P.rows, 0);
    bool kind_dict = v_kind.enc == Enc::Dict;
    fprintf(stderr, "PATH v_kind_dict=%s\n", kind_dict ? "fast" : "general");
    if (V.rows && cthr < v_cost.max) {
        int64_t kc = -1;
        if (kind_dict) kc = v_kind.find_code(kind);
        if (!kind_dict || kc >= 0) {
            v_cost.visit([&](auto cp) { v_pump.visit([&](auto vp) {
                // stored-domain cost threshold: cost > cthr  <=> stored > cthr - base (cthr >= min-1 clamp)
                int64_t ct = std::max(cthr, v_cost.min - 1) - v_cost.base;  // >= -1
                auto body = [&](auto kcodes) {
                    for (uint64_t i = 0; i < V.rows; i++) {
                        if ((int64_t)cp[i] <= ct) continue;
                        if (kcodes) { if ((int64_t)kcodes[i] != kc) continue; }
                        else if (v_kind.str(i) != kind) continue;
                        int64_t r = row_of(v_pump.base + (int64_t)vp[i]);
                        if (r >= 0) svc[r] = 1;
                    }
                };
                if (kind_dict) v_kind.visit_codes(body); else body((const uint8_t*)nullptr);
            }); });
        }
    }

    // ---- qualifying pumps -> compact index 1..nq ----
    std::vector<uint32_t> qrow;  // compact idx-1 -> pump row
    std::vector<uint32_t> cidx(P.rows, 0);
    for (uint64_t i = 0; i < P.rows; i++) if (pok[i] && svc[i]) { qrow.push_back((uint32_t)i); cidx[i] = (uint32_t)qrow.size(); }
    size_t nq = qrow.size();

    std::vector<uint64_t> total(nq + 1, 0);
    if (nq && R.rows && pthr < r_pres.max) {
        // index by r_pump id: fast arrays indexed by id - pmin
        std::vector<uint32_t> idx_by_id;
        bool idarr = pid_dense || arr_map;
        if (idarr) {
            idx_by_id.assign(prange, 0);
            if (pid_dense) idx_by_id = cidx;
            else for (uint64_t k = 0; k < prange; k++) idx_by_id[k] = id2row[k] ? cidx[id2row[k] - 1] : 0;
        }
        int64_t poff = pmin - r_pump.base;  // stored r_pump - poff = id - pmin
        int64_t pt = std::max(pthr, r_pres.min - 1) - r_pres.base;  // stored > pt
        uint64_t nb = R.nblocks;
        std::vector<std::vector<uint32_t>> cnts(T);
        int TT = (int)std::min<uint64_t>(T, std::max<uint64_t>(1, nb));
        parallel_for(nb, TT, [&](size_t b, int tid) {
            if (r_pres.zmax(b) <= pthr) return;
            auto& c = cnts[tid];
            if (c.empty()) c.assign(nq + 1, 0);
            uint64_t lo = R.block_begin(b), hi = R.block_end(b);
            r_pres.visit([&](auto pr) { r_pump.visit([&](auto pp) {
                if (idarr) {
                    const uint32_t* ix = idx_by_id.data();
                    uint32_t* cc = c.data();
                    for (uint64_t i = lo; i < hi; i++) {
                        uint32_t k = ix[(int64_t)pp[i] - poff];
                        cc[k] += ((int64_t)pr[i] > pt);
                    }
                } else {
                    for (uint64_t i = lo; i < hi; i++) {
                        if ((int64_t)pr[i] <= pt) continue;
                        int64_t r = row_of(r_pump.base + (int64_t)pp[i]);
                        if (r >= 0 && cidx[r]) c[cidx[r]]++;
                    }
                }
            }); });
        });
        for (auto& c : cnts) if (!c.empty()) for (size_t k = 1; k <= nq; k++) total[k] += c[k];
    }

    // ---- top 20 by count desc, p_id asc ----
    std::vector<std::pair<uint64_t, int64_t>> res;  // count, idx
    for (size_t k = 1; k <= nq; k++) if (total[k]) res.push_back({total[k], (int64_t)k});
    auto cmp = [&](const std::pair<uint64_t, int64_t>& a, const std::pair<uint64_t, int64_t>& b) {
        if (a.first != b.first) return a.first > b.first;
        return p_id.get(qrow[a.second - 1]) < p_id.get(qrow[b.second - 1]);
    };
    size_t L = std::min<size_t>(20, res.size());
    std::partial_sort(res.begin(), res.begin() + L, res.end(), cmp);
    std::string out;
    char buf[64];
    for (size_t j = 0; j < L; j++) {
        uint32_t row = qrow[res[j].second - 1];
        out.append(buf, format_int(p_id.get(row), buf) - buf);
        out += '|';
        out += p_model.str(row);
        out += '|';
        out.append(buf, format_int((int64_t)res[j].first, buf) - buf);
        out += '\n';
    }
    fwrite(out.data(), 1, out.size(), stdout);
    return 0;
}
