#include "/path/to/AgentDB/ProbeExp/b3_pumps/published/store.h"
#include <cstdio>
#include <cstring>
#include <string>
#include <vector>
#include <unordered_map>
#include <algorithm>
using namespace agentdb;

static int64_t parse_cents(const std::string& s) {
    size_t i = 0; bool neg = false;
    if (i < s.size() && (s[i] == '-' || s[i] == '+')) { neg = s[i] == '-'; i++; }
    int64_t ip = 0; while (i < s.size() && isdigit((unsigned char)s[i])) ip = ip * 10 + (s[i++] - '0');
    int64_t fr = 0; int nd = 0; bool roundup = false;
    if (i < s.size() && s[i] == '.') {
        i++;
        while (i < s.size() && isdigit((unsigned char)s[i])) {
            if (nd < 2) { fr = fr * 10 + (s[i] - '0'); nd++; }
            else if (nd == 2) { roundup = s[i] >= '5'; nd++; }
            i++;
        }
    }
    while (nd < 2) { fr *= 10; nd++; }
    int64_t v = ip * 100 + fr + (roundup ? 1 : 0);
    return neg ? -v : v;
}
static int64_t parse_date(const std::string& s) {
    int y = 0, m = 0, d = 0;
    sscanf(s.c_str(), "%d-%d-%d", &y, &m, &d);
    return days_from_civil(y, (unsigned)m, (unsigned)d);
}

int main(int argc, char** argv) {
    if (argc < 8) { fprintf(stderr, "usage: %s store threads p1..p5\n", argv[0]); return 2; }
    int T = std::max(1, atoi(argv[2]));
    std::string prefix = argv[3];
    int64_t inst_before = parse_date(argv[4]);
    int64_t pthr = parse_cents(argv[5]);
    std::string kind = argv[6];
    int64_t cthr = parse_cents(argv[7]);

    Store st = Store::open(argv[1]);
    const Table &P = st.table("pump"), &R = st.table("reading"), &V = st.table("service");
    const Column &p_id = P.col("p_id"), &p_model = P.col("p_model"), &p_inst = P.col("p_installed");
    const Column &r_pump = R.col("r_pump"), &r_press = R.col("r_pressure");
    const Column &v_pump = V.col("v_pump"), &v_kind = V.col("v_kind"), &v_cost = V.col("v_cost");

    // ---- 1. pump filter: model prefix + installed date ----
    const uint64_t NP = P.rows;
    std::vector<uint8_t> pok(NP, 0);
    auto starts = [&](std::string_view s) { return s.size() >= prefix.size() && memcmp(s.data(), prefix.data(), prefix.size()) == 0; };
    std::vector<uint8_t> model_ok;
    bool model_dict = p_model.enc == Enc::Dict;
    fprintf(stderr, "PATH p_model_dict=%s\n", model_dict ? "fast" : "general");
    if (model_dict) {
        model_ok.resize(p_model.dict_size);
        for (uint32_t c = 0; c < p_model.dict_size; c++) model_ok[c] = starts(p_model.dict_entry(c));
    }
    uint64_t npok = 0;
    p_inst.visit([&](auto ip) {
        for (uint64_t i = 0; i < NP; i++) {
            int64_t d = p_inst.base + (int64_t)ip[i];
            if (d >= inst_before) continue;
            bool m = model_dict ? model_ok[p_model.code(i)] : starts(p_model.str(i));
            if (m) { pok[i] = 1; npok++; }
        }
    });

    // ---- id -> pump row lookup ----
    bool pid_dense = p_id.dense;
    fprintf(stderr, "PATH p_id_dense=%s\n", pid_dense ? "fast" : "general");
    std::unordered_map<int64_t, uint32_t> idmap;
    if (!pid_dense) { idmap.reserve(NP * 2); for (uint64_t i = 0; i < NP; i++) idmap[p_id.get(i)] = (uint32_t)i; }
    auto row_of = [&](int64_t id) -> int64_t {
        if (pid_dense) { int64_t r = id - p_id.base; return (r >= 0 && (uint64_t)r < NP) ? r : -1; }
        auto it = idmap.find(id); return it == idmap.end() ? -1 : (int64_t)it->second;
    };

    // ---- 2. service semi-join: v_kind = $4 and v_cost > $5 ----
    std::vector<uint8_t> qual(NP, 0);
    bool vkind_dict = v_kind.enc == Enc::Dict;
    fprintf(stderr, "PATH v_kind_dict=%s\n", vkind_dict ? "fast" : "general");
    int64_t kcode = vkind_dict ? v_kind.find_code(kind) : 0;
    if (npok > 0 && V.rows > 0 && !(vkind_dict && kcode < 0) && cthr < v_cost.max) {
        const uint64_t NV = V.rows;
        int nT = (int)std::min<uint64_t>(T, std::max<uint64_t>(1, NV / 32768));
        std::vector<std::vector<uint32_t>> hits(nT);
        size_t nchunks = (NV + 32767) / 32768;
        // stored-domain cost threshold
        int64_t cs = cthr - v_cost.base; // stored > cs
        parallel_for(nchunks, nT, [&](size_t ch, int tid) {
            uint64_t b = ch * 32768, e = std::min<uint64_t>(NV, b + 32768);
            auto& H = hits[tid];
            v_cost.visit([&](auto cp) { v_pump.visit([&](auto vp) {
                for (uint64_t i = b; i < e; i++) {
                    if ((int64_t)cp[i] <= cs) continue;
                    if (vkind_dict) { if ((int64_t)v_kind.code(i) != kcode) continue; }
                    else if (v_kind.str(i) != kind) continue;
                    int64_t r = row_of(v_pump.base + (int64_t)vp[i]);
                    if (r >= 0 && pok[r]) H.push_back((uint32_t)r);
                }
            }); });
        });
        for (auto& H : hits) for (uint32_t r : H) qual[r] = 1;
    }
    std::vector<uint32_t> qrows;
    for (uint64_t i = 0; i < NP; i++) if (qual[i]) qrows.push_back((uint32_t)i);
    const uint32_t NQ = (uint32_t)qrows.size();

    std::vector<uint64_t> total(NQ, 0);
    // ---- 3. reading scan ----
    if (NQ > 0 && R.rows > 0 && pthr < r_press.max) {
        // map r_pump stored value -> compact index (NQ = dummy)
        uint64_t range = (uint64_t)(r_pump.max - r_pump.min) + 1;
        bool direct = range <= (1ull << 27);
        fprintf(stderr, "PATH r_pump_range_small=%s\n", direct ? "fast" : "general");
        int64_t off = r_pump.min - r_pump.base; // stored value of min
        std::vector<uint32_t> qidx;
        std::unordered_map<int64_t, uint32_t> qmap;
        if (direct) {
            qidx.assign(range, NQ);
            for (uint32_t q = 0; q < NQ; q++) {
                int64_t id = p_id.get(qrows[q]);
                if (id >= r_pump.min && id <= r_pump.max) qidx[id - r_pump.min] = q;
            }
        } else {
            for (uint32_t q = 0; q < NQ; q++) qmap[p_id.get(qrows[q])] = q;
        }
        int64_t ps64 = pthr - r_press.base; // stored > ps64
        if (ps64 < -1) ps64 = -1;
        const uint64_t NR = R.rows;
        const uint64_t CH = 65536;
        size_t nchunks = (NR + CH - 1) / CH;
        int nT = (int)std::min<uint64_t>(T, nchunks);
        std::vector<std::vector<uint32_t>> cnt(nT);
        parallel_for(nchunks, nT, [&](size_t ch, int tid) {
            auto& C = cnt[tid];
            if (C.empty()) C.assign(NQ + 1, 0);
            uint64_t b = ch * CH, e = std::min<uint64_t>(NR, b + CH);
            if (r_press.zmax(ch) <= pthr && CH == R.block_rows) return;
            uint32_t* c = C.data();
            r_press.visit([&](auto pp) { r_pump.visit([&](auto rp) {
                using PT = std::remove_cv_t<std::remove_reference_t<decltype(pp[0])>>;
                if (direct) {
                    const uint32_t* qi = qidx.data();
                    if (ps64 < 0) {
                        for (uint64_t i = b; i < e; i++) c[qi[(int64_t)rp[i] - off]]++;
                    } else {
                        PT ps = (PT)ps64;
                        for (uint64_t i = b; i < e; i++) {
                            uint32_t q = pp[i] > ps ? qi[(int64_t)rp[i] - off] : NQ;
                            c[q]++;
                        }
                    }
                } else {
                    for (uint64_t i = b; i < e; i++) {
                        if ((int64_t)pp[i] <= ps64) continue;
                        auto it = qmap.find(r_pump.base + (int64_t)rp[i]);
                        if (it != qmap.end()) c[it->second]++;
                    }
                }
            }); });
        });
        for (auto& C : cnt) if (!C.empty()) for (uint32_t q = 0; q < NQ; q++) total[q] += C[q];
    }

    // ---- 4. top 20 ----
    struct Res { uint64_t n; int64_t id; uint32_t row; };
    std::vector<Res> res;
    for (uint32_t q = 0; q < NQ; q++) if (total[q]) res.push_back({total[q], p_id.get(qrows[q]), qrows[q]});
    auto cmp = [](const Res& a, const Res& b) { return a.n != b.n ? a.n > b.n : a.id < b.id; };
    size_t k = std::min<size_t>(20, res.size());
    std::partial_sort(res.begin(), res.begin() + k, res.end(), cmp);
    std::string out;
    char buf[64];
    for (size_t i = 0; i < k; i++) {
        out.append(buf, format_int(res[i].id, buf) - buf); out += '|';
        out += p_model.str(res[i].row); out += '|';
        out.append(buf, format_int((int64_t)res[i].n, buf) - buf); out += '\n';
    }
    fwrite(out.data(), 1, out.size(), stdout);
    return 0;
}
