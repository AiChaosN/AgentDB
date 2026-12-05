#include "store.h"
#include <unordered_map>
#include <cmath>
#include <atomic>
#include <memory>
#include <sys/mman.h>
using namespace agentdb;



// Row slice [b, b+n) of a numeric / dict-code column, indexed relative to b.
struct RelSeq { uint64_t b; uint64_t operator[](size_t j) const { return b + j; } };
template <class F> static inline void slice(const Column& c, int fd, uint64_t b, uint32_t n, void* buf, F&& f) {
    if (c.enc == Enc::Seq) { f(RelSeq{b}); return; }
    const int w = c.width;
    const void* p = (const char*)c.data + b * (uint64_t)w;
    if (fd >= 0) {
        size_t want = (size_t)n * w;
        if (pread(fd, buf, want, (off_t)(b * (uint64_t)w)) == (ssize_t)want) p = buf;
    }
    switch (w) {
        case 1: f((const uint8_t*)p); break;
        case 2: f((const uint16_t*)p); break;
        case 4: f((const uint32_t*)p); break;
        default: f((const uint64_t*)p); break;
    }
}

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

    Store st = Store::open(argv[1], false, [](const std::string& t, const std::string& c) {
        if (t == "reading") return c == "r_pump" || c == "r_day" || c == "r_pressure" || c == "r_note";
        if (t == "pump") return c == "p_id" || c == "p_fw";
        return false;
    });
    const Table &R = st.table("reading"), &P = st.table("pump");
    const Column &r_pump = R.col("r_pump"), &r_day = R.col("r_day"), &r_pres = R.col("r_pressure"),
                 &r_note = R.col("r_note");
    const Column &p_id = P.col("p_id"), &p_fw = P.col("p_fw");

    // ---- groups: fw_major per pump row
    std::vector<std::string> gname;
    std::unordered_map<std::string, uint32_t> gidx;
    std::string_view last_mj; uint32_t last_g = 0; bool have_last = false;
    auto gid_of = [&](std::string_view fw) {
        size_t dot = fw.find('.');
        std::string_view mjv = fw.substr(0, dot == std::string_view::npos ? fw.size() : dot);
        if (have_last && mjv == last_mj) return last_g;
        std::string mj(mjv);
        auto it = gidx.find(mj);
        uint32_t g;
        if (it != gidx.end()) g = it->second;
        else { g = (uint32_t)gname.size(); gidx.emplace(mj, g); gname.push_back(mj); }
        last_mj = mjv; last_g = g; have_last = true;   // mjv points into the store mapping or into fw (alive for the call)
        return g;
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
#ifdef FORCE_GENERAL
    bool dense = false;
#else
    bool dense = p_id.dense;
#endif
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
#ifdef FORCE_GENERAL
    bool day_sorted = false;
#else
    bool day_sorted = r_day.sorted;
#endif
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
    bool skip_note = text.empty();
    bool none_match = false;
    if (!skip_note && note_dict) {
        bool all = true, any = false;
        for (uint32_t c = 0; c < r_note.dict_size; c++) { all &= note_ok[c] != 0; any |= note_ok[c] != 0; }
        if (all) skip_note = true;
        if (!any) none_match = true;
    }
    if (none_match) hi = lo;
    const uint64_t CH = 65536;
    uint64_t nch = hi > lo ? (hi - lo + CH - 1) / CH : 0;
    // performance heuristic only: about one thread per 512K rows of the scanned range (fault/spawn overhead dominates beyond)
#ifndef RPT
#define RPT (1u << 18)
#endif
    const uint64_t ROWS_PER_THREAD = RPT;
    uint64_t want_t = hi > lo ? (hi - lo + ROWS_PER_THREAD - 1) / ROWS_PER_THREAD : 1;
    int TT = (int)std::max<uint64_t>(1, std::min<uint64_t>({(uint64_t)T, nch, want_t}));
    // per-thread state in one zeroed allocation, each thread's region padded to cache lines (no false sharing):
    // NC copies of {cnt[G], sum[G]} (several copies break store-to-load chains when there are few groups)
    // and a bitmap of pump rows seen.
    const uint32_t NC = G <= 1024 ? 4 : 1;
    const uint64_t GS = ((uint64_t)G + 7) / 8 * 8;            // uint64 per copy, multiple of 64 bytes
    const uint64_t CS = NC == 4 ? GS : 0;                      // copy stride used by the hot loop
    const uint64_t BW = (P.rows + 64) / 64;                    // bitmap words
    const uint64_t REG = (2 * NC * GS + (BW + 7) / 8 * 8) + 8; // uint64 per thread region (+1 line gap)
    uint64_t* tstate = (uint64_t*)aligned_alloc(64, REG * TT * 8);
    memset(tstate, 0, REG * TT * 8);
    // single thread: aggregate per pump row (no group lookup / dependency chains in the loop), fold afterwards
    const bool per_pump_mode = TT == 1;
    std::vector<uint64_t> pcnt_v(per_pump_mode ? P.rows : 0);
    std::vector<int64_t> psum_v(per_pump_mode ? P.rows : 0);
    uint64_t* pcnt = pcnt_v.data(); int64_t* psum = psum_v.data();
    auto t_cnt = [&](int tid) { return tstate + (uint64_t)tid * REG; };
    auto t_sum = [&](int tid) { return (int64_t*)(tstate + (uint64_t)tid * REG + NC * GS); };
    auto t_bits = [&](int tid) { return tstate + (uint64_t)tid * REG + 2 * NC * GS; };

    const uint32_t* gop = grp_of_pump.data();
    auto pump_row = [&](int64_t pv) -> uint64_t {
        if (dense) return (uint64_t)(pv - p_id.base);
        auto it = std::lower_bound(keymap.begin(), keymap.end(), std::make_pair(pv, (uint32_t)0));
        return it->second;
    };
    const bool need_idx = !skip_note || !day_sorted;

    std::atomic<size_t> nextc{0};
    // column slices: pread into small per-thread buffers (no page-table work) or, if unavailable, the mapping
    auto open_data = [&](const Column& c) -> int {
#ifndef NO_PREAD
        if (TT == 1) return -1;   // single thread: the mapping is faster; several threads: pread avoids fault contention
        if (c.enc != Enc::For && c.enc != Enc::Dict) return -1;
        return ::open((std::string(argv[1]) + "/" + c.table + "/" + c.name + ".data").c_str(), O_RDONLY);
#else
        (void)c; return -1;
#endif
    };
    const int fd_pump = open_data(r_pump), fd_pres = open_data(r_pres), fd_note = open_data(r_note);

    auto chunk = [&](size_t ci, int tid) {
        uint64_t cb = lo + ci * CH, ce = std::min(hi, cb + CH);
        uint64_t* cnt = t_cnt(tid); int64_t* sum = t_sum(tid); uint64_t* bits = t_bits(tid);
        constexpr uint32_t SB = 4096;
        alignas(64) uint8_t mask[SB];
        alignas(64) uint16_t idx[SB];
        alignas(64) uint64_t bufp[SB], bufr[SB];
        alignas(64) uint16_t bufn[SB];
        for (uint64_t b = cb; b < ce; b += SB) {
            const uint64_t e = std::min(ce, b + SB);
            const uint32_t n = (uint32_t)(e - b);
            uint32_t k = 0;
            if (need_idx) {
                if (skip_note) memset(mask, 1, n);
                else if (note_dict) {
                    const uint8_t* ok = note_ok.data();
                    slice(r_note, fd_note, b, n, bufn, [&](auto codes) { for (uint32_t j = 0; j < n; j++) mask[j] = ok[codes[j]]; });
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
                    r_day.visit([&](auto d) { for (uint32_t j = 0; j < n; j++) mask[j] &= (r_day.base + (int64_t)d[b + j]) >= since; });
                }
                for (uint32_t j = 0; j < n; j++) { idx[k] = (uint16_t)j; k += mask[j]; }
                if (k == 0) continue;
            }
            slice(r_pump, fd_pump, b, n, bufp, [&](auto pp) { slice(r_pres, fd_pres, b, n, bufr, [&](auto pr) {
                auto run = [&](auto rowf, auto per_pump) {
                    auto body = [&](uint32_t j, uint32_t c) __attribute__((always_inline)) {
                        uint64_t row = rowf(pp[j]);
                        if constexpr (std::decay_t<decltype(per_pump)>::value) {
                            (void)c; pcnt[row]++; psum[row] += (int64_t)pr[j];
                        } else {
                            uint64_t g = gop[row] + c * CS;
                            cnt[g]++; sum[g] += (int64_t)pr[j];
                            bits[row >> 6] |= 1ull << (row & 63);
                        }
                    };
                    if (need_idx) {
                        uint32_t q = 0;
                        for (; q + 4 <= k; q += 4) { body(idx[q], 0); body(idx[q + 1], 1); body(idx[q + 2], 2); body(idx[q + 3], 3); }
                        for (; q < k; q++) body(idx[q], 0);
                    } else {
                        uint32_t j = 0;
                        for (; j + 4 <= n; j += 4) { body(j, 0); body(j + 1, 1); body(j + 2, 2); body(j + 3, 3); }
                        for (; j < n; j++) body(j, 0);
                    }
                };
                auto dfun = [&](auto v) __attribute__((always_inline)) { return (uint64_t)(shift + (int64_t)v); };
                auto gfun = [&](auto v) { return pump_row(r_pump.base + (int64_t)v); };
                if (per_pump_mode) {
                    if (dense) run(dfun, std::true_type{}); else run(gfun, std::true_type{});
                } else {
                    if (dense) run(dfun, std::false_type{}); else run(gfun, std::false_type{});
                }
            }); });
        }
    };
    if (nch > 0) {
        std::function<void(int)> job = [&](int tid) {
            size_t ci;
            while ((ci = nextc.fetch_add(1, std::memory_order_relaxed)) < nch) chunk(ci, tid);
        };
        if (TT == 1) job(0);
        else parallel_for(TT, TT, [&](size_t, int tid) { job(tid); });
    }

    // ---- merge
    std::vector<uint64_t> cnt(G, 0), pumps(G, 0);
    std::vector<int64_t> sum(G, 0);
    for (int tid = 0; tid < TT; tid++)
        for (uint32_t c = 0; c < NC; c++)
            for (uint32_t g = 0; g < G; g++) { cnt[g] += t_cnt(tid)[c * GS + g]; sum[g] += t_sum(tid)[c * GS + g]; }
    uint64_t* bits0 = t_bits(0);
    for (int tid = 1; tid < TT; tid++) { uint64_t* bt = t_bits(tid); for (uint64_t w = 0; w < BW; w++) bits0[w] |= bt[w]; }
    if (per_pump_mode) {
        for (uint64_t i = 0; i < P.rows; i++)
            if (pcnt[i]) { uint32_t g = gop[i]; cnt[g] += pcnt[i]; sum[g] += psum[i]; pumps[g]++; }
    } else {
        for (uint64_t i = 0; i < P.rows; i++) pumps[gop[i]] += (bits0[i >> 6] >> (i & 63)) & 1;
    }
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
