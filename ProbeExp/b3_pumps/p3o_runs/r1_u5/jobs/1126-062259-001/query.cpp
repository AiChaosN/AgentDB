#include "store.h"
#include <unordered_map>
#include <cmath>
using namespace agentdb;

static bool parse_date(const char* s, int64_t& out) {
    // accept YYYY-MM-DD (DuckDB CAST); be tolerant of 1-2 digit month/day
    int y = 0, m = 0, d = 0; char c1, c2;
    if (sscanf(s, "%d%c%d%c%d", &y, &c1, &m, &c2, &d) != 5 || c1 != '-' || c2 != '-') return false;
    out = days_from_civil(y, (unsigned)m, (unsigned)d);
    return true;
}

static void fmt_double(double v, char* buf) {
    for (int p = 15; p <= 17; p++) {
        snprintf(buf, 64, "%.*g", p, v);
        if (strtod(buf, nullptr) == v) return;
    }
}

int main(int argc, char** argv) {
    if (argc < 5) { fprintf(stderr, "usage: %s store threads text since\n", argv[0]); return 2; }
    int T = std::max(1, atoi(argv[2]));
    std::string text = argv[3];
    int64_t since;
    if (!parse_date(argv[4], since)) { fprintf(stderr, "bad date\n"); return 2; }

    Store st = Store::open(argv[1]);
    const Table &R = st.table("reading"), &P = st.table("pump");
    const Column &r_pump = R.col("r_pump"), &r_day = R.col("r_day"), &r_pres = R.col("r_pressure"),
                 &r_note = R.col("r_note");
    const Column &p_id = P.col("p_id"), &p_fw = P.col("p_fw");

    // ---- groups: fw_major per pump row
    std::vector<std::string> gname;
    std::unordered_map<std::string, uint32_t> gidx;
    auto gid_of = [&](std::string_view fw) {
        size_t dot = fw.find('.');
        std::string mj(fw.substr(0, dot == std::string_view::npos ? fw.size() : dot));
        auto it = gidx.find(mj);
        if (it != gidx.end()) return it->second;
        uint32_t g = (uint32_t)gname.size(); gidx.emplace(mj, g); gname.push_back(mj); return g;
    };
    std::vector<uint32_t> grp_of_pump(P.rows);
    if (p_fw.enc == Enc::Dict) {
        std::vector<uint32_t> gcode(p_fw.dict_size);
        for (uint32_t c = 0; c < p_fw.dict_size; c++) gcode[c] = gid_of(p_fw.dict_entry(c));
        p_fw.visit_codes([&](auto codes) { for (uint64_t i = 0; i < P.rows; i++) grp_of_pump[i] = gcode[codes[i]]; });
    } else {
        for (uint64_t i = 0; i < P.rows; i++) grp_of_pump[i] = gid_of(p_fw.str(i));
    }
    const uint32_t G = (uint32_t)gname.size();

    // ---- pump key -> row
    bool dense = p_id.dense;
    fprintf(stderr, "PATH p_id_dense=%s\n", dense ? "fast" : "general");
    std::vector<std::pair<int64_t, uint32_t>> keymap;  // general path: sorted (key,row)
    if (!dense) {
        keymap.resize(P.rows);
        for (uint64_t i = 0; i < P.rows; i++) keymap[i] = {p_id.get(i), (uint32_t)i};
        std::sort(keymap.begin(), keymap.end());
    }
    // pump-indexed group array adjusted so that index = r_pump stored value
    // fast: row = r_pump.base + stored - p_id.base
    const int64_t shift = r_pump.base - p_id.base;

    // ---- row range
    uint64_t lo = 0, hi = R.rows;
    bool day_sorted = r_day.sorted;
    fprintf(stderr, "PATH r_day_sorted=%s\n", day_sorted ? "fast" : "general");
    if (day_sorted) lo = r_day.lower_bound_row(since);

    // ---- note match
    bool note_dict = r_note.enc == Enc::Dict;
    fprintf(stderr, "PATH r_note_dict=%s\n", note_dict ? "fast" : "general");
    std::vector<uint8_t> note_ok;
    if (note_dict) {
        note_ok.resize(std::max<uint32_t>(r_note.dict_size, 1) + 65536, 0);
        for (uint32_t c = 0; c < r_note.dict_size; c++)
            note_ok[c] = r_note.dict_entry(c).find(text) != std::string_view::npos;
    }

    // ---- per-thread state
    const uint64_t CH = 65536;
    uint64_t nch = hi > lo ? (hi - lo + CH - 1) / CH : 0;
    int TT = (int)std::max<uint64_t>(1, std::min<uint64_t>((uint64_t)T, nch));
    struct TS { std::vector<uint64_t> cnt; std::vector<int64_t> sum; uint8_t* seen = nullptr; };
    std::vector<TS> ts(TT);
    for (auto& t : ts) { t.cnt.assign(G, 0); t.sum.assign(G, 0); t.seen = (uint8_t*)calloc(P.rows + 1, 1); }

    const uint32_t* gop = grp_of_pump.data();
    auto pump_row = [&](int64_t pv) -> uint64_t {
        if (dense) return (uint64_t)(pv - p_id.base);
        auto it = std::lower_bound(keymap.begin(), keymap.end(), std::make_pair(pv, (uint32_t)0));
        return it->second;
    };

    bool skip_note = text.empty();
    parallel_for(nch, TT, [&](size_t ci, int tid) {
        uint64_t b = lo + ci * CH, e = std::min(hi, b + CH);
        TS& t = ts[tid];
        uint64_t* cnt = t.cnt.data(); int64_t* sum = t.sum.data(); uint8_t* seen = t.seen;
        // match mask for this chunk
        uint8_t mask[CH];
        if (skip_note) memset(mask, 1, e - b);
        else if (note_dict) {
            r_note.visit_codes([&](auto codes) { for (uint64_t i = b; i < e; i++) mask[i - b] = note_ok[codes[i]]; });
        } else {
            std::string_view tx(text);
            r_note.visit_offsets([&](auto off) {
                for (uint64_t i = b; i < e; i++) {
                    std::string_view s(r_note.bytes + off[i], off[i + 1] - off[i]);
                    mask[i - b] = s.find(tx) != std::string_view::npos;
                }
            });
        }
        if (!day_sorted) {
            r_day.visit([&](auto d) { for (uint64_t i = b; i < e; i++) mask[i - b] &= (r_day.base + (int64_t)d[i]) >= since; });
        }
        r_pump.visit([&](auto pp) { r_pres.visit([&](auto pr) {
            if (dense) {
                for (uint64_t i = b; i < e; i++) {
                    if (!mask[i - b]) continue;
                    uint64_t row = (uint64_t)(shift + (int64_t)pp[i]);
                    uint32_t g = gop[row];
                    cnt[g]++; sum[g] += (int64_t)pr[i]; seen[row] = 1;
                }
            } else {
                for (uint64_t i = b; i < e; i++) {
                    if (!mask[i - b]) continue;
                    uint64_t row = pump_row(r_pump.base + (int64_t)pp[i]);
                    uint32_t g = gop[row];
                    cnt[g]++; sum[g] += (int64_t)pr[i]; seen[row] = 1;
                }
            }
        }); });
    });

    // ---- merge
    std::vector<uint64_t> cnt(G, 0), pumps(G, 0);
    std::vector<int64_t> sum(G, 0);
    for (auto& t : ts) for (uint32_t g = 0; g < G; g++) { cnt[g] += t.cnt[g]; sum[g] += t.sum[g]; }
    for (int k = 1; k < TT; k++) { uint8_t* a = ts[0].seen; uint8_t* s = ts[k].seen; for (uint64_t i = 0; i < P.rows; i++) a[i] |= s[i]; }
    for (uint64_t i = 0; i < P.rows; i++) pumps[gop[i]] += ts[0].seen[i];
    for (uint32_t g = 0; g < G; g++) sum[g] += r_pres.base * (int64_t)cnt[g];

    std::vector<uint32_t> ord;
    for (uint32_t g = 0; g < G; g++) if (cnt[g]) ord.push_back(g);
    std::sort(ord.begin(), ord.end(), [&](uint32_t a, uint32_t b) {
        if (cnt[a] != cnt[b]) return cnt[a] > cnt[b];
        return gname[a] < gname[b];
    });
    std::string out;
    char buf[64];
    for (uint32_t g : ord) {
        out += gname[g]; out += '|';
        out += std::to_string(cnt[g]); out += '|';
        out += std::to_string(pumps[g]); out += '|';
        fmt_double((double)sum[g] / (double)cnt[g] / 100.0, buf);
        out += buf; out += '\n';
    }
    fwrite(out.data(), 1, out.size(), stdout);
    return 0;
}
